from sqlalchemy import select
import json
import logging
from datetime import datetime, timezone
from pathlib import Path

from packages.audit import append_audit_event, daily_hash_chain
from packages.automation_status import watchdog_result_ok
from packages.db import FilingJob, Incident, MessageDecision, RawMessage, get_session
from packages.incident.extractor import classify_and_upsert_incident
from packages.nyc311.legal_export import export_legal_bundle as export_bundle_impl
from packages.nyc311.replacement_export import export_elevator_replacement_bundle as export_replacement_bundle_impl
from packages.nyc311.planner import OWNER_REVIEW_READY, ensure_filing_job_for_incident, ensure_filing_jobs
from packages.run_lock import try_file_lock
from packages.nyc311.tracker import sync_all_case_statuses, status_sync_lock
from packages.public_records.sync import sync_public_records as sync_public_records_impl
from packages.public_records.sync import sync_replacement_watchdog as sync_replacement_watchdog_impl
from packages.sheets.sync import (
    sync_311_cases_to_sheets,
    sync_311_queue_to_sheets,
    sync_coverage_to_sheets,
    sync_dashboard_to_sheets,
    sync_decisions_to_sheets,
    sync_incidents_to_sheets,
    sync_public_updates_to_sheets,
    sync_replacement_watchdog_to_sheets,
)


def sync_all_sheets() -> None:
    # Each generated view is independent. A failed operator table must not
    # prevent residents from receiving incident or watchdog updates.
    failures = []
    for sync in (
        sync_incidents_to_sheets,
        sync_dashboard_to_sheets,
        sync_coverage_to_sheets,
        sync_311_cases_to_sheets,
        sync_311_queue_to_sheets,
        sync_decisions_to_sheets,
        sync_replacement_watchdog_to_sheets,
        sync_public_updates_to_sheets,
    ):
        try:
            sync()
        except Exception as exc:
            failures.append(f"{sync.__name__}: {exc}")
    if failures:
        raise RuntimeError("Spreadsheet updates failed: " + "; ".join(failures))


def _safe_sync_sheets():
    try:
        sync_all_sheets()
    except Exception as exc:
        append_audit_event("SHEETS_SYNC_SKIPPED", None, {"error": str(exc)[:300]})
        return False
    return True


ARCHIVE_MESSAGE_SOURCES = frozenset({"export", "export_media", "zip_import"})


def _allow_filing_job_for_message(raw: RawMessage, *, previously_decided: bool) -> bool:
    return not previously_decided and (raw.source or "").casefold() not in ARCHIVE_MESSAGE_SOURCES


def _notify_committed_phone_reviews(session):
    if session.info.pop("notify_owner_after_commit", False):
        from packages.nyc311 import handoff_alerts

        try:
            handoff_alerts.dispatch()
        except Exception as exc:
            # The filing snapshot retries the same persisted job and deduplicated notice.
            logging.getLogger(__name__).warning(
                "Phone review dispatch needs retry (%s)", type(exc).__name__
            )


def process_message(message_id: str, *, sync_sheets: bool = True, allow_filing_job: bool | None = None):
    with get_session() as session:
        raw = session.get(RawMessage, message_id)
        if not raw:
            return {"ok": False, "error": "missing raw message"}
        from packages.whatsapp.media import enrich_public_attachment_references

        raw.attachments = enrich_public_attachment_references(raw.message_id, raw.attachments)
        previously_decided = session.get(MessageDecision, message_id) is not None
        incident_id = classify_and_upsert_incident(
            session,
            raw,
            allow_filing_job=(
                allow_filing_job is not False
                and _allow_filing_job_for_message(raw, previously_decided=previously_decided)
            ),
        )
        queued = sum(1 for row in session.new if isinstance(row, FilingJob))
        session.commit()
        _notify_committed_phone_reviews(session)

    append_audit_event("PROCESS_MESSAGE", message_id, {"incident_id": incident_id, "queued_jobs": queued})
    if sync_sheets:
        _safe_sync_sheets()
    daily_hash_chain()
    return {"ok": True, "incident_id": incident_id, "queued_jobs": queued}


def process_pending_messages(limit: int = 100, *, latest_first: bool = False, resync_sheets: bool = True):
    order = RawMessage.ts_epoch.desc().nullslast() if latest_first else RawMessage.ts_epoch.asc().nullsfirst()

    with get_session() as session:
        pending_ids = [
            mid
            for (mid,) in session.execute(
                select(RawMessage.message_id)
                .outerjoin(MessageDecision, MessageDecision.message_id == RawMessage.message_id)
                .where(MessageDecision.message_id.is_(None))
                .order_by(order)
                .limit(limit)
            ).all()
        ]

    processed = 0
    errors = 0
    queued_count = 0
    for message_id in pending_ids:
        try:
            with get_session() as session:
                raw = session.get(RawMessage, message_id)
                if raw is None or session.get(MessageDecision, message_id) is not None:
                    continue
                from packages.whatsapp.media import enrich_public_attachment_references

                raw.attachments = enrich_public_attachment_references(raw.message_id, raw.attachments)
                classify_and_upsert_incident(
                    session,
                    raw,
                    allow_filing_job=_allow_filing_job_for_message(raw, previously_decided=False),
                )
                queued_count += sum(1 for row in session.new if isinstance(row, FilingJob))
                session.commit()
                _notify_committed_phone_reviews(session)
            processed += 1
        except Exception as exc:
            errors += 1
            append_audit_event("PROCESS_PENDING_MESSAGE_ERROR", message_id, {"error": str(exc)[:300]})

    with get_session() as session:
        remaining = session.query(RawMessage).outerjoin(
            MessageDecision, MessageDecision.message_id == RawMessage.message_id
        ).filter(MessageDecision.message_id.is_(None)).count()
        incidents = session.query(Incident).count()
        decisions = session.query(MessageDecision).count()

    if resync_sheets:
        _safe_sync_sheets()

    result = {
        "ok": True,
        "pending_selected": len(pending_ids),
        "processed_total": processed,
        "errors_total": errors,
        "remaining_pending": remaining,
        "incidents_total": incidents,
        "decisions_total": decisions,
        "queued_jobs": queued_count,
    }
    append_audit_event("PROCESS_PENDING_MESSAGES", None, result)
    daily_hash_chain()
    return result


def full_resync_sheets():
    ok = _safe_sync_sheets()
    append_audit_event("FULL_RESYNC_SHEETS", None, {"ok": ok})
    daily_hash_chain()
    return {"ok": ok}


def _model_review_failed(decision: MessageDecision | None) -> bool:
    if decision is None:
        return False
    try:
        primary = json.loads(decision.llm_json or '{}')
        final = json.loads(decision.final_json or '{}')
    except (ValueError, TypeError):
        return False
    if not isinstance(primary, dict) or not isinstance(final, dict):
        return False
    from packages.incident.source_observation import required
    if required():
        if final.get('source_review_pending'):
            return True
        if (final.get('observation') or {}).get('review_status')=='error':
            return True
        if (final.get('observation') or {}).get('review_status')=='completed' and decision.chosen_source in {'source_observation','audited_source_observation'}:
            return False
    if str(decision.chosen_source or '').startswith('review') and final.get('review_status') == 'completed':
        return False
    return primary.get('review_status') == 'error'


def retry_failed_model_reviews(*, limit: int = 25, lock_path: Path | None = None) -> dict:
    """Recover recent failed reviews independently of the next phone export.

    Reprocessing always disables filing. Only a successfully recovered live
    report from the last 24 hours may then enter normal filing eligibility.
    Historical exports, old reports and uncertain jobs retain their fences.
    """
    from packages.incident import extractor
    from packages.incident.cross_source_reconciliation import _recompute_incident_materialization
    from packages.llm.openai_client import llm_enabled
    from packages.tasker_capture import LIVE_CAPTURE_SOURCES
    if not llm_enabled():
        return {'ok': False, 'state': 'disabled', 'recovered': 0, 'queued_jobs': 0}
    lock_path = lock_path or Path.home() / '.local/state/tenant-issue-os/chat-export-pipeline.lock'
    with try_file_lock(lock_path) as acquired:
        if not acquired:
            return {'ok': True, 'state': 'export_pipeline_busy', 'recovered': 0, 'queued_jobs': 0}
        now = int(datetime.now(timezone.utc).timestamp())
        with get_session() as session:
            candidates = session.scalars(select(MessageDecision)
                .join(RawMessage, RawMessage.message_id == MessageDecision.message_id)
                .where(RawMessage.ts_epoch >= now - 14 * 86400,
                       ((MessageDecision.llm_json.contains('"review_status"') & MessageDecision.llm_json.contains('"error"'))
                        | (MessageDecision.final_json.contains('"review_status"') & MessageDecision.final_json.contains('"error"'))
                        | MessageDecision.final_json.contains('"source_review_pending": true')))
                .order_by(RawMessage.ts_epoch)).all()
            ids = [row.message_id for row in candidates if _model_review_failed(row)][:max(1, min(limit, 100))]
        result = {'ok': True, 'state': 'ready', 'selected': len(ids), 'recovered': 0, 'queued_jobs': 0}
        if not ids:
            from packages.llm import provider_health
            if provider_health.public_status().get('has_error'):
                # Detect restored credit even when all backlog entries were
                # independently reviewed. Never send tenant content in a probe.
                try:
                    import os
                    from packages.llm.openai_client import call_openai_json
                    checked=call_openai_json('Return only JSON {"ok":true}',model=os.environ.get('OPENAI_MODEL','gpt-4.1-mini'),max_output_tokens=32)
                    if checked.get('ok') is not True:raise RuntimeError('invalid probe')
                except Exception:
                    result.update(ok=False,state='provider_blocked')
        previous_mode = extractor.LLM_MODE
        extractor.LLM_MODE = 'all'
        provider_failed=False
        try:
            for message_id in ids:
                with get_session() as session:
                    decision = session.scalar(select(MessageDecision).where(MessageDecision.message_id == message_id).with_for_update(skip_locked=True))
                    if not _model_review_failed(decision):
                        continue
                    raw = session.get(RawMessage, message_id)
                    if raw is None:
                        continue
                    if provider_failed:
                        from packages.incident.source_observation import deterministic_live_observation, required
                        if not required() or raw.source not in LIVE_CAPTURE_SOURCES or not deterministic_live_observation(raw.text or ''):
                            continue
                    touched = {decision.incident_id} if decision.incident_id else set()
                    prior_has_filing = bool(decision.incident_id and (
                        session.scalar(select(FilingJob.job_id).where(FilingJob.incident_id==decision.incident_id).limit(1)) is not None
                        or session.scalar(select(ServiceRequestCase.id).where(ServiceRequestCase.incident_id==decision.incident_id).limit(1)) is not None))
                    incident_id = classify_and_upsert_incident(session, raw, allow_filing_job=False)
                    refreshed = session.get(MessageDecision, message_id)
                    if prior_has_filing:
                        final=json.loads(refreshed.final_json or '{}');final['recovery_prior_filing']=True
                        refreshed.final_json=json.dumps(final)
                    if _model_review_failed(refreshed):
                        refreshed.needs_review = True
                        session.commit()
                        result.update(ok=False, state='review_failed')
                        provider_failed=True
                        continue  # Still recover later exact statements without another API call.
                    if incident_id:
                        touched.add(incident_id)
                    for identifier in touched:
                        incident = session.get(Incident, identifier)
                        if incident is not None:
                            _recompute_incident_materialization(session, incident, rebuild_summary=True)
                    session.commit()
                    result['recovered'] += 1
        finally:
            extractor.LLM_MODE = previous_mode
        # All recovered messages, including later restorations, must be durable
        # before evaluating any filing. Never queue halfway through a replay.
        with get_session() as session:
            candidates=session.scalars(select(MessageDecision).join(RawMessage).where(
                RawMessage.ts_epoch>=now-14*86400,
                ((MessageDecision.llm_json.contains('"review_status"') & MessageDecision.llm_json.contains('"error"'))
                 | (MessageDecision.final_json.contains('"review_status"') & MessageDecision.final_json.contains('"error"'))
                 | MessageDecision.final_json.contains('"source_review_pending": true')))).all()
            remaining=sum(_model_review_failed(row) for row in candidates)
            result['remaining_reviews']=remaining
            if remaining:
                result.update(ok=False,state='review_failed' if provider_failed else 'review_backlog')
            elif result['recovered']:
                # Includes eligible work recovered in an earlier bounded batch;
                # the normal planner retains history, receipts and attempt fences.
                recent_live=session.scalars(select(Incident).join(MessageDecision,MessageDecision.incident_id==Incident.incident_id).join(RawMessage).where(
                    RawMessage.source.in_(LIVE_CAPTURE_SOURCES),RawMessage.ts_epoch>=now-86400,
                    ~MessageDecision.final_json.contains('"recovery_prior_filing": true'),
                    Incident.status!='closed')).unique().all()
                before={row.job_id for row in session.scalars(select(FilingJob))}
                for incident in recent_live:
                    ensure_filing_job_for_incident(session,incident)
                session.flush()
                result['queued_jobs']=len([row for row in session.scalars(select(FilingJob).where(FilingJob.state.in_(('pending', OWNER_REVIEW_READY)))) if row.job_id not in before])
            session.commit()
            _notify_committed_phone_reviews(session)
        if result['recovered']:
            _safe_sync_sheets()
        append_audit_event('RETRY_FAILED_MODEL_REVIEWS', None, result)
        return result


def reprocess_last_n(n: int):
    with get_session() as session:
        msgs = session.query(RawMessage).order_by(RawMessage.ts_epoch.desc().nullslast()).limit(n).all()
        for raw in reversed(msgs):
            classify_and_upsert_incident(session, raw, allow_filing_job=False)
        session.commit()
    _safe_sync_sheets()
    append_audit_event("REPROCESS_LAST_N", None, {"n": n, "queued_jobs": 0})
    daily_hash_chain()
    return {"ok": True, "queued_jobs": 0}


def queue_311_jobs():
    with get_session() as session:
        jobs = ensure_filing_jobs(session)
        session.commit()
    _safe_sync_sheets()
    append_audit_event("QUEUE_311_JOBS", None, {"queued": len(jobs)})
    return {"ok": True, "queued": len(jobs)}


def sync_311_statuses():
    with status_sync_lock() as acquired:
        if not acquired:
            return {"ok": True, "action": "status_refresh_already_running", "deferred": 1}
        return _sync_311_statuses_locked()


def _sync_311_statuses_locked():
    from packages.nyc311.health import record_status_sync
    with get_session() as session:
        results = sync_all_case_statuses(session, commit_each=True)
        session.commit()
    summary = getattr(results, 'summary', {'ok': True, 'updated': len(results)})
    record_status_sync(summary)
    if results:
        _safe_sync_sheets()
    append_audit_event(
        "SYNC_311_STATUSES",
        None,
        {**summary, "sheet_sync": "updated" if results else "skipped_no_changes"},
    )
    return summary


def sync_public_records():
    with get_session() as session:
        result = sync_public_records_impl(session)
        session.commit()
    result = _complete_watchdog_sync(result)
    append_audit_event("SYNC_PUBLIC_RECORDS", None, result)
    return result


def resync_replacement_watchdog(*, fetched_rows=None):
    with get_session() as session:
        result = sync_replacement_watchdog_impl(session, fetched_rows=fetched_rows)
        session.commit()
    result = _complete_watchdog_sync(result)
    append_audit_event("RESYNC_REPLACEMENT_WATCHDOG", None, result)
    return result


def _complete_watchdog_sync(result):
    """A committed database update alone is not a successful public refresh."""
    result = dict(result)
    result["sheet_errors"] = 0
    result["sheet_readback_ok"] = False
    try:
        sync_replacement_watchdog_to_sheets()
        from scripts.audit_public_watchdog_tabs import run_audit

        audit = run_audit(retries=2, retry_sleep=2, limit=3)
        if not audit.get("ok"):
            raise RuntimeError("Public watchdog Sheet readback did not match the verified renderer or freshness contract.")
        result["sheet_readback_ok"] = True
    except Exception as exc:
        result["sheet_errors"] = 1
        # Details stay in the operator audit log, not unauthenticated health.
        append_audit_event("WATCHDOG_SHEETS_SYNC_FAILED", None, {"error": str(exc)[:300]})
    result["ok"] = watchdog_result_ok({**result, "ok": True})
    return result


def export_legal_bundle():
    with get_session() as session:
        result = export_bundle_impl(session)
    append_audit_event("EXPORT_LEGAL_BUNDLE", None, result)
    return {"ok": True, **result}


def export_elevator_replacement_bundle():
    with get_session() as session:
        result = export_replacement_bundle_impl(session)
    append_audit_event("EXPORT_ELEVATOR_REPLACEMENT_BUNDLE", None, result)
    return {"ok": True, **result}
