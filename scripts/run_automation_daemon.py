from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from packages.local_env import load_local_env_file

load_local_env_file()

from packages.audit import append_audit_event, daily_hash_chain
from packages.automation_status import (
    public_record_retry_seconds,
    public_record_sync_seconds,
    update_watchdog_status,
    watchdog_result_ok,
    write_automation_status,
)
from packages.db import get_session
from packages.nyc311.portal_worker import run_portal_filing_once, release_verified_sign_in_holds
from packages.nyc311 import session_health, form_contract, filing_health
from packages.worker_jobs import full_resync_sheets, process_pending_messages, resync_replacement_watchdog, sync_311_statuses
from packages.worker_jobs import retry_failed_model_reviews
from packages.public_records.sync import fetch_public_record_rows
from packages.llm.openai_client import llm_enabled
from scripts.audit_public_tenant_log import run_audit as run_public_tenant_log_audit


def _env_bool(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _env_int(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, str(default)))
    except Exception:
        return default


def _log(message: str) -> None:
    print(message, flush=True)


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def _record_audit_event(kind: str, message_id: str | None, meta: dict) -> None:
    try:
        append_audit_event(kind, message_id, meta)
        daily_hash_chain()
    except Exception as exc:
        # Audit storage must not turn a recoverable dependency outage into a
        # permanently stalled automation daemon.
        _log(f"audit persistence error: {exc}")


def _write_automation_status(*, state: str, poll_seconds: int, last_error: str = "") -> None:
    try:
        write_automation_status(
            state=state,
            poll_seconds=poll_seconds,
            last_cycle_at=_now_iso(),
            last_error=last_error,
        )
    except Exception as exc:
        _log(f"automation status write error: {exc}")


def _run_step(label: str, func):
    try:
        return func()
    except Exception as exc:
        _record_audit_event("AUTOMATION_STEP_ERROR", None, {"step": label, "error": str(exc)[:500]})
        _log(f"{label} error: {exc}")
        return None


def _run_work_step(label: str, func, *, poll_seconds: int):
    _write_automation_status(state="working", poll_seconds=poll_seconds)
    return _run_step(label, func)


def _run_watchdog_step(*, poll_seconds: int, interval_seconds: int, fetched=None) -> dict:
    _write_automation_status(state="working", poll_seconds=poll_seconds)
    if fetched is None:
        update_watchdog_status(state="working", interval_seconds=interval_seconds)
    try:
        result = resync_replacement_watchdog() if fetched is None else resync_replacement_watchdog(fetched_rows=fetched.result())
    except Exception as exc:
        result = {"ok": False, "source_errors": None, "sheet_errors": None}
        update_watchdog_status(
            state="degraded", interval_seconds=interval_seconds, result=result, error=str(exc)[:500]
        )
        _record_audit_event("AUTOMATION_STEP_ERROR", None, {"step": "replacement watchdog sync", "error": str(exc)[:500]})
        _log(f"replacement watchdog sync error: {exc}")
        return result
    if not isinstance(result, dict):
        result = {"ok": False, "source_errors": None, "sheet_errors": None}
    succeeded = watchdog_result_ok(result)
    update_watchdog_status(
        state="ready" if succeeded else "degraded", interval_seconds=interval_seconds, result=result
    )
    if not succeeded:
        _record_audit_event(
            "AUTOMATION_STEP_ERROR", None,
            {"step": "replacement watchdog sync", "error": "Incomplete source or Sheet sync", "source_errors": result.get("source_errors"), "sheet_errors": result.get("sheet_errors", 0)},
        )
    return result


def _refresh_filing_snapshot():
    from packages.nyc311 import owner_history
    from packages.nyc311.phone_browser import reconcile_waiting
    _run_step("Verify a city receipt from the owner's Safari tab", reconcile_waiting)
    with get_session() as session:
        counts = filing_health.snapshot(session)
        owner_waiting = counts.get("needs_human") or counts.get("ready_for_owner") or owner_history.waiting_for_alert(session, time.time())
    if owner_waiting:
        from packages.nyc311.handoff_alerts import dispatch
        notice = _run_step("311 verification alert", dispatch)
        write_automation_status(filing_health._path(), verification_alert=notice or {"state":"error"})
    return counts


def _poll_watchdog(executor, pending, *, poll_seconds, interval_seconds):
    # Only network reads run off-loop. Database commits, Sheet publication and
    # status writes keep their usual serial ordering in the automation process.
    if pending is None:
        update_watchdog_status(state="working", interval_seconds=interval_seconds)
        return executor.submit(fetch_public_record_rows), None
    if not pending.done():
        return pending, None
    return None, _run_watchdog_step(poll_seconds=poll_seconds, interval_seconds=interval_seconds, fetched=pending)


def _watchdog_next_delay(result: object, interval_seconds: int) -> int:
    return interval_seconds if watchdog_result_ok(result) else public_record_retry_seconds(interval_seconds)


def _status_next_delay(result: object, interval_seconds: int) -> int:
    if not isinstance(result, dict) or result.get("ok") is not True:
        return min(interval_seconds, 300)
    # Cached checks can age out while the selected batch is being refreshed.
    # That leaves no deferred rows, but coverage is still incomplete. Only a
    # complete receipt may return to the normal hourly schedule.
    if result.get("deferred", 0) or result.get("coverage_complete") is not True:
        return min(interval_seconds, 60)
    return interval_seconds


def _public_tenant_log_qa() -> dict[str, object]:
    days = max(1, _env_int("AUTOMATION_PUBLIC_TENANT_LOG_AUDIT_DAYS", 30))
    result = run_public_tenant_log_audit(days=days, resync=False, retries=3, retry_sleep=5.0, limit=5)
    from packages.source_quality_status import save as save_source_quality
    save_source_quality(result)
    missing_count = len(result.get("missing_recent_rows") or [])
    unexpected_count = len(result.get("unexpected_recent_rows") or [])
    missing_source_count = len(result.get("missing_source_rows") or [])
    meta: dict[str, object] = {
        "ok": bool(result.get("ok")),
        "days": days,
        "expected_recent_rows": result.get("expected_recent_rows"),
        "live_recent_rows": result.get("live_recent_rows"),
        "source_recent_rows": result.get("source_recent_rows"),
        "missing_recent_rows": missing_count,
        "unexpected_recent_rows": unexpected_count,
        "missing_source_rows": missing_source_count,
        "expected_latest_update": result.get("expected_latest_update"),
        "live_latest_update": result.get("live_latest_update"),
    }
    if result.get("ok"):
        _record_audit_event("PUBLIC_TENANT_LOG_QA_OK", None, meta)
        return meta

    # A failed live read is not evidence that the rendered sheet is wrong.
    # Retrying a full sync in that state only adds write pressure and can turn a
    # temporary Google Sheets quota error into a sustained repair loop.
    if result.get("live_read_error"):
        deferred = {**meta, "repair_skipped": "live_read_error"}
        _record_audit_event("PUBLIC_TENANT_LOG_QA_DEFERRED", None, deferred)
        return deferred

    source_truth = result.get('source_truth') or {}
    if source_truth.get('unreviewed_sources'):
        if result.get('full_tenant_log_ok') is False:
            # Publish reviewed rows and the backlog notice, without promoting
            # any unreviewed source or calling the incomplete audit successful.
            delayed = run_public_tenant_log_audit(days=days,resync=True,retries=3,retry_sleep=5.0,limit=5)
            save_source_quality(delayed)
        deferred = {**meta, 'repair_skipped':'source_review_required',
                    'unreviewed_sources':len(source_truth['unreviewed_sources'])}
        _record_audit_event('PUBLIC_TENANT_LOG_QA_REVIEW_REQUIRED',None,deferred)
        return deferred

    _record_audit_event("PUBLIC_TENANT_LOG_QA_MISMATCH", None, meta)
    repaired = run_public_tenant_log_audit(days=days, resync=True, retries=5, retry_sleep=8.0, limit=5)
    save_source_quality(repaired)
    repair_meta = {
        **meta,
        "repair_ok": bool(repaired.get("ok")),
        "repair_missing_recent_rows": len(repaired.get("missing_recent_rows") or []),
        "repair_unexpected_recent_rows": len(repaired.get("unexpected_recent_rows") or []),
        "repair_missing_source_rows": len(repaired.get("missing_source_rows") or []),
        "repair_source_recent_rows": repaired.get("source_recent_rows"),
        "repair_live_latest_update": repaired.get("live_latest_update"),
    }
    _record_audit_event(
        "PUBLIC_TENANT_LOG_QA_REPAIRED" if repaired.get("ok") else "PUBLIC_TENANT_LOG_QA_REPAIR_FAILED",
        None,
        repair_meta,
    )
    return repair_meta


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run the Tenant Issue OS automation loop.")
    parser.add_argument("--headful", action="store_true", help="Run Playwright with a visible browser window.")
    parser.add_argument("--skip-lookup", action="store_true", help="Skip portal status lookup after successful submissions.")
    parser.add_argument("--poll-seconds", type=int, help="Heartbeat and scheduler interval between automation cycles.")
    parser.add_argument("--filing-idle-seconds", type=int, help="Time between filing scans after an empty queue (default: 900).")
    parser.add_argument("--error-sleep-seconds", type=int, help="Sleep after an unexpected automation error.")
    parser.add_argument("--status-sync-seconds", type=int, help="How often to run NYC311 case-status sync. Use 0 to disable.")
    parser.add_argument("--public-record-sync-seconds", type=int, help="How often to run replacement-watchdog public-record sync. Use 0 to disable.")
    parser.add_argument("--public-tenant-log-audit-seconds", type=int, help="How often to QA the public Tenant Log. Use 0 to disable.")
    parser.add_argument("--burst-size", type=int, help="Maximum filing jobs to process per cycle.")
    parser.add_argument("--between-jobs-seconds", type=int, help="Pause between successful filing jobs in the same cycle.")
    parser.add_argument("--startup-catchup-limit", type=int, help="Process up to this many undecided raw messages before the main loop starts.")
    return parser.parse_args()


def main() -> None:
    load_local_env_file()
    args = parse_args()

    headless = not args.headful
    verify_lookup = not args.skip_lookup
    poll_seconds = max(10, args.poll_seconds or _env_int("AUTOMATION_POLL_SECONDS", 60))
    filing_idle_seconds = max(poll_seconds, args.filing_idle_seconds or _env_int("AUTOMATION_FILING_IDLE_SECONDS", 900))
    error_sleep_seconds = max(10, args.error_sleep_seconds or _env_int("AUTOMATION_ERROR_SLEEP_SECONDS", 30))
    status_sync_seconds = max(0, args.status_sync_seconds if args.status_sync_seconds is not None else _env_int("AUTOMATION_STATUS_SYNC_SECONDS", 3600))
    public_record_interval_seconds = max(
        0,
        args.public_record_sync_seconds
        if args.public_record_sync_seconds is not None
        else public_record_sync_seconds(),
    )
    public_tenant_log_audit_seconds = max(
        0,
        args.public_tenant_log_audit_seconds
        if args.public_tenant_log_audit_seconds is not None
        else _env_int("AUTOMATION_PUBLIC_TENANT_LOG_AUDIT_SECONDS", 1800),
    )
    burst_size = max(1, args.burst_size or _env_int("AUTOMATION_BURST_SIZE", 2))
    between_jobs_seconds = max(0, args.between_jobs_seconds or _env_int("AUTOMATION_BETWEEN_JOBS_SECONDS", 5))
    startup_catchup_limit = max(0, args.startup_catchup_limit if args.startup_catchup_limit is not None else _env_int("AUTOMATION_STARTUP_CATCHUP_LIMIT", 200))

    _write_automation_status(state="starting", poll_seconds=poll_seconds)

    _log(
        "automation loop starting "
        f"headless={headless} verify_lookup={verify_lookup} poll_seconds={poll_seconds} "
        f"filing_idle_seconds={filing_idle_seconds} "
        f"status_sync_seconds={status_sync_seconds} public_record_sync_seconds={public_record_interval_seconds} "
        f"public_tenant_log_audit_seconds={public_tenant_log_audit_seconds} burst_size={burst_size} "
        f"startup_catchup_limit={startup_catchup_limit}"
    )
    _record_audit_event(
        "AUTOMATION_LOOP_STARTED",
        None,
        {
            "headless": headless,
            "verify_lookup": verify_lookup,
            "poll_seconds": poll_seconds,
            "filing_idle_seconds": filing_idle_seconds,
            "status_sync_seconds": status_sync_seconds,
            "public_record_sync_seconds": public_record_interval_seconds,
            "public_tenant_log_audit_seconds": public_tenant_log_audit_seconds,
            "burst_size": burst_size,
            "startup_catchup_limit": startup_catchup_limit,
        },
    )

    if startup_catchup_limit > 0:
        catchup = _run_step("startup catch-up", lambda: process_pending_messages(limit=startup_catchup_limit, resync_sheets=False))
        if catchup and (catchup.get("pending_selected") or catchup.get("errors_total")):
            _log(f"startup catch-up result: {catchup}")
        if catchup and (catchup.get("processed_total") or catchup.get("queued_jobs")):
            _run_work_step("startup sheets sync", full_resync_sheets, poll_seconds=poll_seconds)

    # A restart with no new messages is ready before the first periodic audit.
    # Long-running scheduled steps refresh their own working heartbeat below.
    _write_automation_status(state="ready", poll_seconds=poll_seconds)

    next_status_sync_at = time.monotonic() if status_sync_seconds > 0 else None
    watchdog_reader = ThreadPoolExecutor(max_workers=1, thread_name_prefix="public-records") if public_record_interval_seconds else None
    watchdog_pending = None
    next_public_record_sync_at = time.monotonic() if public_record_interval_seconds > 0 else None
    if public_record_interval_seconds == 0:
        update_watchdog_status(state="disabled", interval_seconds=0)
    next_public_tenant_log_audit_at = time.monotonic() if public_tenant_log_audit_seconds > 0 else None
    next_filing_poll_at = time.monotonic()
    review_retry_seconds = max(60, _env_int('AUTOMATION_REVIEW_RETRY_SECONDS', 900))
    next_review_retry_at = time.monotonic() if llm_enabled() else None
    next_session_check_at = time.monotonic() if session_health.configured() and _env_bool('AUTO_FILE_ENABLED', False) else None
    next_form_check_at = next_session_check_at

    while True:
        did_work = False
        try:
            if next_form_check_at is not None and time.monotonic() >= next_form_check_at:
                entry = _run_step('NYC311 public form contract', lambda: form_contract.save(form_contract.probe()))
                # Renew halfway through the receipt's lifetime, independently of saved login checks.
                delay = form_contract.MAX_PROBE_AGE_SECONDS // 2 if entry and entry.get('state') == 'entry_verified' else 300
                next_form_check_at = time.monotonic() + delay
            if next_session_check_at is not None and time.monotonic() >= next_session_check_at:
                auth = _run_work_step('NYC311 session check', session_health.check_saved_session, poll_seconds=poll_seconds)
                if auth and auth.get('state') == 'ready':
                    _run_step('resume verified sign-in holds', release_verified_sign_in_holds)
                _log(f"NYC311 session check: {auth}")
                next_session_check_at = time.monotonic() + (session_health.check_interval_seconds() if auth and auth.get('state') == 'ready' else 300)
            if time.monotonic() >= next_filing_poll_at:
                processed = 0
                filing_delay_seconds = poll_seconds
                while processed < burst_size:
                    result = _run_work_step(
                        "portal filing",
                        lambda: run_portal_filing_once(headless=headless, verify_lookup=verify_lookup),
                        poll_seconds=poll_seconds,
                    )
                    if result is None:
                        # A failed query is not evidence that the queue is empty.
                        break
                    job_meta = result.get("job")
                    if job_meta is None and result.get("job_id") is None:
                        filing_delay_seconds = filing_idle_seconds
                        break
                    processed += 1
                    did_work = True
                    _log(f"portal filing result: {result}")
                    if not result.get("ok"):
                        break
                    filing_delay_seconds = max(5, min(poll_seconds, between_jobs_seconds or poll_seconds))
                    if processed < burst_size and between_jobs_seconds:
                        time.sleep(between_jobs_seconds)
                _run_step('new filing outcome snapshot', _refresh_filing_snapshot)
                next_filing_poll_at = time.monotonic() + filing_delay_seconds

            now = time.monotonic()
            if next_review_retry_at is not None and now >= next_review_retry_at:
                review = _run_work_step('failed model review recovery', retry_failed_model_reviews, poll_seconds=poll_seconds)
                if review and (review.get('recovered') or not review.get('ok')):
                    _log(f"failed model review recovery: {review}")
                if review and review.get('queued_jobs'):
                    next_filing_poll_at = time.monotonic()
                next_review_retry_at = time.monotonic() + (review_retry_seconds if review and review.get('ok') else min(review_retry_seconds, 300))
            if next_public_tenant_log_audit_at is not None and now >= next_public_tenant_log_audit_at:
                result = _run_work_step("public Tenant Log QA", _public_tenant_log_qa, poll_seconds=poll_seconds)
                if result is not None:
                    _log(f"public Tenant Log QA result: {result}")
                    did_work = True
                next_public_tenant_log_audit_at = time.monotonic() + public_tenant_log_audit_seconds

            if next_public_record_sync_at is not None and now >= next_public_record_sync_at:
                watchdog_pending, result = _poll_watchdog(watchdog_reader, watchdog_pending, poll_seconds=poll_seconds, interval_seconds=public_record_interval_seconds)
                if result is not None:
                    _log(f"replacement watchdog sync result: {result}")
                    did_work = True
                    next_public_record_sync_at = time.monotonic() + _watchdog_next_delay(result, public_record_interval_seconds)

            if next_status_sync_at is not None and now >= next_status_sync_at:
                result = _run_work_step("status sync", sync_311_statuses, poll_seconds=poll_seconds)
                if result is not None:
                    _log(f"status sync result: {result}")
                    did_work = True
                next_status_sync_at = time.monotonic() + _status_next_delay(result, status_sync_seconds)

        except KeyboardInterrupt:
            _record_audit_event("AUTOMATION_LOOP_STOPPED", None, {"reason": "keyboard_interrupt"})
            _write_automation_status(state="stopped", poll_seconds=poll_seconds)
            raise
        except Exception as exc:
            _record_audit_event("AUTOMATION_LOOP_ERROR", None, {"error": str(exc)[:500]})
            _write_automation_status(state="error", poll_seconds=poll_seconds, last_error=str(exc)[:500])
            _log(f"automation error: {exc}")
            time.sleep(error_sleep_seconds)
            continue

        _write_automation_status(state="ready", poll_seconds=poll_seconds)
        sleep_seconds = poll_seconds if not did_work else max(5, min(poll_seconds, between_jobs_seconds or poll_seconds))
        # Maintenance work can shift heartbeat timing; do not sleep past the
        # next filing scan or the next active batch.
        time.sleep(min(sleep_seconds, max(0, next_filing_poll_at - time.monotonic())))


if __name__ == "__main__":
    main()
