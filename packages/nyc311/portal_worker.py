from __future__ import annotations

import json
from collections.abc import Callable, Collection
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import select

from packages.audit import append_audit_event
from packages.db import FilingJob, Incident, ServiceRequestCase, get_session
from packages.nyc311.planner import (
    SUBMISSION_UNCERTAIN_JOB_STATES,
    _payload_sha256,
    claim_next_job,
    claimed_filing_job_is_current,
    live_source_hold,
    now_iso,
    recover_cancelled_filing_job,
    skip_if_already_owned,
    try_filing_lock,
)
from packages.nyc311.portal import PortalHumanVerificationRequired, PortalSubmissionCancelled, PortalSubmissionUncertain, lookup_service_request_status, submit_elevator_complaint
from packages.nyc311.tracker import apply_portal_lookup_status, create_case_from_filing_job
from packages.worker_jobs import _safe_sync_sheets
from packages.nyc311 import form_contract, session_health


def release_verified_sign_in_holds() -> int:
    """Resume only known pre-submit sign-in holds after a fresh auth check."""
    status = session_health.public_status()
    try:
        age = (datetime.now(timezone.utc) - datetime.fromisoformat(status['last_checked_at'])).total_seconds()
    except (KeyError, TypeError, ValueError):
        return 0
    if status.get('state') != 'ready' or not 0 <= age <= 60:
        return 0
    count = 0
    with get_session() as session:
        rows = session.scalars(select(FilingJob).where(
            FilingJob.state == 'awaiting_human_verification',
            FilingJob.last_error == 'NYC311 sign-in requires user verification',
        ).with_for_update(skip_locked=True)).all()
        for job in rows:
            if job.completed_at or 'final submit armed' in (job.notes or ''):
                continue
            job.state = 'pending'
            job.claimed_at = None
            job.last_error = None
            job.updated_at = now_iso()
            job.notes = _append_note(job.notes, 'sign-in freshly verified; normal eligibility, attempt-limit and duplicate checks still required')
            count += 1
        session.commit()
    if count:
        _safe_sync_sheets()
    return count


def _append_note(existing: str | None, extra: str) -> str:
    extra = extra.strip()
    if not extra:
        return (existing or "")[:2000]
    if not existing:
        return extra[:2000]
    extra = extra[:2000]
    available = max(0, 2000 - len(extra) - 3)
    return f"{existing[:available]} | {extra}" if available else extra


def _release_before_click(job, reason):
    """Return one reserved claim to the pending queue inside the caller's transaction."""
    job.state = "pending"
    job.claimed_at = None
    job.attempts = max(0, int(job.attempts or 0) - 1)
    job.last_error = reason
    job.updated_at = now_iso()


def _defer_for_unresolved_source(session, job):
    hold = live_source_hold(session, json.loads(job.payload_json or "{}"))
    if not hold:
        return False
    _release_before_click(job, "Filing source hold: " + hold)
    session.commit()
    return True


def _owns_final_submission(session, job):
    if not try_filing_lock(session):
        _release_before_click(job, "Filing queue busy before final submission")
        session.commit()
        return False
    if skip_if_already_owned(session, job):
        session.commit()
        return False
    return True


def _begin_submission(
    job_id: int,
    *,
    incident_ids: Collection[str] | None = None,
    incident_validator: Callable[[object, Incident], bool] | None = None,
    before_submit: Callable[[], bool] | None = None,
) -> bool:
    """Durably fence the final click before any external submission can occur."""
    with get_session() as session:
        job = session.scalar(select(FilingJob).where(FilingJob.job_id == job_id).with_for_update())
        if job is None:
            return False
        if incident_ids is not None and job.incident_id not in incident_ids:
            return False
        if job.state != "claimed" or _defer_for_unresolved_source(session, job):
            return False
        incident = None
        if job.incident_id:
            incident = session.scalar(select(Incident).where(Incident.incident_id == job.incident_id).with_for_update())
        if not claimed_filing_job_is_current(session, job):
            return False
        if incident_validator is not None and (incident is None or not incident_validator(session, incident)):
            return False
        if before_submit is None and not _owns_final_submission(session, job):
            return False
        if before_submit is not None:
            try:
                if before_submit() is not True:
                    return False
                if (_defer_for_unresolved_source(session, job) or not claimed_filing_job_is_current(session, job)
                        or not _owns_final_submission(session, job)):
                    return False
            except Exception:
                return False
        job.state = "submitting"
        job.updated_at = now_iso()
        job.notes = _append_note(job.notes, "final submit armed; receipt reconciliation required before any retry")
        session.commit()
        return True


def _audit(kind: str, job_id: int, details: dict[str, Any]) -> None:
    # Audit/reporting failures cannot change a known external submission into
    # retryable work. The job state and receipt are committed independently.
    try:
        append_audit_event(kind, str(job_id), details)
    except Exception:
        pass


def _visible_review_is_current(job_id, digest):
    from packages.nyc311.planner import _filing_payload_is_current
    with get_session() as session:
        job = session.scalar(select(FilingJob).where(FilingJob.job_id == job_id).with_for_update())
        return bool(job and try_filing_lock(session) and job.state == "submitting"
                    and _payload_sha256(job) == digest and _filing_payload_is_current(session, job)
                    and not live_source_hold(session, json.loads(job.payload_json)))


def _submission_failure(job_id: int, exc: Exception, *, receipt=None) -> dict[str, Any]:
    unknown = receipt is not None or isinstance(exc, PortalSubmissionUncertain)
    state = "submission_unknown" if unknown else "failed"
    persistence_error = None
    try:
        with get_session() as session:
            job = session.scalar(select(FilingJob).where(FilingJob.job_id == job_id).with_for_update())
            if job is not None:
                unknown = unknown or job.state in SUBMISSION_UNCERTAIN_JOB_STATES
                if job.state == "submitted":
                    # Another receipt reconciliation may already have completed.
                    state = "submitted"
                elif job.state not in {"claimed", "failed", "pending"} | SUBMISSION_UNCERTAIN_JOB_STATES:
                    state = job.state
                else:
                    state = "submission_unknown" if unknown else "failed"
                    job.state = state
                    job.updated_at = now_iso()
                    job.last_error = str(exc)[:2000]
                    job.notes = _append_note(job.notes, "receipt reconciliation required; do not retry" if unknown else "failed before final submit in portal_playwright")
                    if receipt is not None:
                        job.notes = _append_note(job.notes, f"portal_receipt={receipt.service_request_number}")
                    if getattr(exc, "evidence_path", None):
                        job.notes = _append_note(job.notes, f"outcome_evidence={exc.evidence_path}")
                    session.commit()
    except Exception as persist_exc:
        # In the uncertain path, the earlier committed 'submitting' fence still
        # prevents stale-claim recovery even when the database is unavailable.
        persistence_error = str(persist_exc)[:500]
    meta = {"error": str(exc)[:500], "state": state}
    if receipt is not None:
        meta["service_request_number"] = receipt.service_request_number
    if persistence_error:
        meta["persistence_error"] = persistence_error
    _audit("PORTAL_FILING_SUBMISSION_UNKNOWN" if unknown else "PORTAL_FILING_FAILED", job_id, meta)
    return {"ok": False, "state": state, "submission_unknown": unknown, **meta}


def run_portal_filing_once(
    *,
    headless: bool = True,
    verify_lookup: bool = True,
    incident_ids: Collection[str] | None = None,
    incident_validator: Callable[[object, Incident], bool] | None = None,
    before_submit: Callable[[], bool] | None = None,
    resume_human_job_id: int | None = None,
    resume_payload_sha256: str | None = None,
    human_verification_timeout_seconds: int = 0,
) -> dict[str, Any]:
    if human_verification_timeout_seconds and headless:
        raise ValueError("Human verification requires a visible browser")
    if resume_human_job_id is not None and (headless or human_verification_timeout_seconds <= 0):
        raise ValueError("Resuming a human-verification job requires a visible browser and a bounded wait")
    scope = {}
    if incident_ids is not None:
        scope["incident_ids"] = incident_ids
    if incident_validator is not None:
        scope["incident_validator"] = incident_validator
    with get_session() as session:
        resumed = None
        if resume_human_job_id is not None:
            resumed = session.scalar(select(FilingJob).where(FilingJob.job_id == resume_human_job_id).with_for_update())
            if (resumed is None or resumed.state != "awaiting_human_verification"
                    or resumed.completed_at or "final submit armed" in (resumed.notes or "")):
                return {"ok": False, "job": None, "error": "job_not_awaiting_human_verification"}
            if resume_payload_sha256 is not None:
                if _payload_sha256(resumed) != resume_payload_sha256:
                    return {"ok": False, "job": None, "error": "handoff_payload_changed"}
            # A verification hold is recorded only before the final fence. Return
            # that claim, then re-claim this exact job under the normal limits.
            _release_before_click(resumed, None)
            scope["incident_ids"] = frozenset({resumed.incident_id})
            session.flush()
        job, skipped = claim_next_job(session, **scope)
        if resumed is not None and job is not None and job.job_id != resume_human_job_id:
            session.rollback()
            return {"ok": False, "job": None, "error": "human_verification_resume_deferred"}
        if resumed is not None and job is None and resumed.state == "pending":
            session.rollback()
            return {"ok": False, "job": None, "error": "human_verification_resume_deferred"}
        session.commit()
        if skipped:
            _safe_sync_sheets()
        if not job:
            return {"ok": True, "job": None}
        job_id = int(job.job_id)
        job_meta = {"job_id": job_id, "incident_id": job.incident_id}
        payload = json.loads(job.payload_json or "{}")
        claimed_digest = _payload_sha256(job)

    try:
        submission = submit_elevator_complaint(
            payload,
            headless=headless,
            submit_live=True,
            before_submit=lambda: _begin_submission(job_id, **scope, **({"before_submit": before_submit} if before_submit is not None else {})),
            **({"human_verification_timeout_seconds": human_verification_timeout_seconds,
                "confirm_armed": lambda: _visible_review_is_current(job_id, claimed_digest)}
               if human_verification_timeout_seconds else {}),
        )
        if not submission.service_request_number:
            raise RuntimeError("Portal submission finished without a service request number")
    except form_contract.PortalContractBlocked as exc:
        with get_session() as session:
            job = session.scalar(select(FilingJob).where(FilingJob.job_id == job_id).with_for_update())
            if job is not None and job.state == "claimed":
                job.state = "blocked_portal"
                job.updated_at = now_iso()
                job.last_error = str(exc)
                job.claimed_at = None
                session.commit()
            state = job.state if job is not None else "missing"
        _audit("PORTAL_FILING_ADAPTER_BLOCKED", job_id, {"reason": exc.reason, "revision": form_contract.ADAPTER_REVISION})
        return {"ok": False, "job": job_meta, "state": state, "reason": exc.reason}
    except PortalHumanVerificationRequired as exc:
        with get_session() as session:
            job = session.scalar(select(FilingJob).where(FilingJob.job_id == job_id).with_for_update())
            # Only a known pre-submit claim may enter this state. Never clear a
            # submitting/unknown fence if a concurrent path already armed it.
            if job is not None and job.state == "claimed":
                job.state = "awaiting_human_verification"
                job.claimed_at = None
                job.updated_at = now_iso()
                job.last_error = str(exc)
                job.notes = _append_note(job.notes, f"human verification required ({exc.reason}); no final submission click occurred")
                if exc.evidence_path:
                    job.notes = _append_note(job.notes, f"review={exc.evidence_path}")
                session.commit()
            state = job.state if job is not None else "missing"
        _audit("PORTAL_FILING_HUMAN_VERIFICATION_REQUIRED", job_id, {"state": state, "reason": exc.reason})
        if state == "awaiting_human_verification":
            from packages.nyc311.handoff_alerts import dispatch
            try:
                dispatch()
            except Exception as error:
                # The durable hold survives an unavailable phone or notification service.
                _audit("PORTAL_FILING_ALERT_ERROR", job_id, {"reason": type(error).__name__})
        _safe_sync_sheets()
        return {"ok": False, "job": job_meta, "job_id": job_id, "state": state,
                "human_verification_required": state == "awaiting_human_verification", "reason": exc.reason}
    except PortalSubmissionCancelled as exc:
        with get_session() as session:
            job = session.scalar(select(FilingJob).where(FilingJob.job_id == job_id).with_for_update())
            state = "missing"
            if job:
                state = recover_cancelled_filing_job(session, job)
                if state == "skipped":
                    job.last_error = None
                    job.notes = _append_note(job.notes, "cancelled at portal review; filing is ineligible or already has a receipt")
                session.commit()
        _safe_sync_sheets()
        _audit("PORTAL_FILING_CANCELLED", job_id, {"reason": str(exc)[:500], "state": state})
        return {"ok": state in {"pending", "skipped", "submitted"}, "job": job_meta, "job_id": job_id, "skipped": state == "skipped", "requeued": state == "pending", "state": state, "reason": str(exc)}
    except Exception as exc:
        failure = _submission_failure(job_id, exc)
        _safe_sync_sheets()
        return {"job": job_meta, "job_id": job_id, **failure}

    # Store the externally issued receipt first. A slow/broken optional lookup
    # must never leave a successfully submitted request in a retryable state.
    try:
        with get_session() as session:
            job = session.scalar(select(FilingJob).where(FilingJob.job_id == job_id).with_for_update())
            if not job:
                raise RuntimeError(f"Claimed filing job {job_id} disappeared before completion")
            job.filing_channel = "portal_playwright"
            if submission.review_screenshot_path:
                job.notes = _append_note(job.notes, f"review={submission.review_screenshot_path}")
            if submission.confirmation_screenshot_path:
                job.notes = _append_note(job.notes, f"confirmation={submission.confirmation_screenshot_path}")
            if job.state != "submitting":
                raise PortalSubmissionUncertain("Receipt returned without committed final-submit fence")
            prior = session.scalar(select(ServiceRequestCase).where(
                ServiceRequestCase.service_request_number == submission.service_request_number
            ).with_for_update())
            if prior is not None and prior.filing_job_id != job_id:
                raise PortalSubmissionUncertain("City receipt already belongs to another or unlinked case")
            create_case_from_filing_job(session, job=job, sr_number=submission.service_request_number)
            session.commit()
    except Exception as exc:
        failure = _submission_failure(job_id, exc, receipt=submission)
        _safe_sync_sheets()
        return {"job": job_meta, "job_id": job_id, **failure}

    lookup = None
    lookup_verified = False
    if verify_lookup:
        try:
            lookup = lookup_service_request_status(submission.service_request_number, headless=headless)
            if not (isinstance(lookup, dict) and lookup.get("error")):
                with get_session() as session:
                    case = session.scalar(select(ServiceRequestCase).where(ServiceRequestCase.service_request_number == submission.service_request_number))
                    if case is not None:
                        lookup_verified = apply_portal_lookup_status(case, lookup)
                        session.commit()
        except Exception as exc:
            lookup_verified = False
            lookup = {"error": str(exc)}
            _audit("PORTAL_FILING_LOOKUP_FAILED", job_id, {"service_request_number": submission.service_request_number, "error": str(exc)[:500]})

    _safe_sync_sheets()
    _audit(
        "PORTAL_FILING_SUBMITTED",
        job_id,
        {
            "service_request_number": submission.service_request_number,
            "address_id": submission.address_id,
            "login_used": submission.login_used,
        },
    )
    return {
        "ok": True,
        "job": job_meta,
        "job_id": job_id,
        "service_request_number": submission.service_request_number,
        "address_text": submission.address_text,
        "address_id": submission.address_id,
        "review_screenshot_path": submission.review_screenshot_path,
        "confirmation_screenshot_path": submission.confirmation_screenshot_path,
        "lookup_verified": lookup_verified,
        "lookup": lookup.__dict__ if hasattr(lookup, "__dict__") else lookup,
    }
