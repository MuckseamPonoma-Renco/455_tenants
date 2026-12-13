from __future__ import annotations

import hashlib
import json
import os
import re
from collections.abc import Callable, Collection
from datetime import datetime, timedelta, timezone
from sqlalchemy import or_, select, text
from sqlalchemy.orm import object_session
from packages.db import FilingJob, Incident, MessageDecision, RawMessage, ServiceRequestCase, get_session
from packages.incident.dedupe import dedupe_open_elevator_continuations
from packages.incident.rules import classify_rules, CONTEXTUAL_CONFIRMED_OUTAGE, declarative_elevator_text
from packages.incident.reconcile import (
    close_superseded_open_elevator_incidents,
    repair_unbounded_elevator_restore_attachments,
)
from packages.nyc311.drafts import build_filing_draft
from packages.nyc311.filing_identity import FilingIdentity, filing_identity


ACTIONABLE_ELEVATOR_EVENTS = {"outage", "still_out", "new_issue"}
OWNER_REVIEW_READY = "owner_review_ready"
SUBMISSION_UNCERTAIN_JOB_STATES = frozenset({"submitting", "submission_unknown"})
EQUIVALENT_JOB_STATES = frozenset({"awaiting_approval", "approved", "pending", "claimed", "submitted", "awaiting_human_verification", OWNER_REVIEW_READY, "blocked_portal"}) | SUBMISSION_UNCERTAIN_JOB_STATES
CLAIM_BLOCKING_EQUIVALENT_JOB_STATES = frozenset({"claimed", "submitted", "awaiting_human_verification", OWNER_REVIEW_READY, "blocked_portal"}) | SUBMISSION_UNCERTAIN_JOB_STATES
PRE_SUBMISSION_JOB_STATES = frozenset({"awaiting_approval", "approved", "pending", "claimed", "failed", "awaiting_human_verification", OWNER_REVIEW_READY})
REFRESHABLE_JOB_STATES = frozenset({"awaiting_approval", "approved", "pending", "failed"})
FILING_APPROVAL_PHRASE = "APPROVED \u2014 GO LIVE"
APPROVAL_HASH_PREFIX = "approval_payload_sha256="
CLAIM_HASH_PREFIX = "claimed_payload_sha256="


ELEVATOR_ACTIONABLE_COMPLAINT_RE = re.compile(
    r"\b("
    r"out\s+of\s+(?:service|order)|not\s+working|broken|stuck|dead|"
    r"no\s+(?:the\s+)?(?:north|south|left|right)\s+(?:elevator|lift|one|side)|"
    r"not\s+(?:the\s+)?(?:north|south|left|right)\s+(?:elevator|lift)|"
    r"(?:the\s+)?(?:north|south|left|right)\s+(?:one|side)\s+(?:is\s+|are\s+|was\s+|were\s+|still\s+)?(?:out|down|dead|broken|stuck|not\s+working)|"
    r"only\s+(?:the\s+)?(?:north|south|left|right)\s+(?:elevator|lift|one|side)?\s*(?:is\s+)?(?:working|functioning|operational|running|in\s+service)|"
    r"(?:elevators?|lifts?|north|south|left|right|they|it)\s+(?:is\s+|are\s+|was\s+|were\s+|still\s+)?out|"
    r"(?:elevators?|lifts?|north|south|left|right|they|it)\s+(?:is\s+|are\s+|was\s+|were\s+|still\s+)?down|"
    r"shutdown|shut\s*off|trapped|entrapment|"
    r"alarm|"
    r"stopping\s+on\s+(?:each|every|all)\s+floor|floor[- ]by[- ]floor|"
    r"skip(?:s|ped|ping)?\s+(?:(?:a|our|my|the)\s+)?floor|irregular\s+floor|unavailable|"
    r"won[’']?t\s+open|wouldn[’']?t\s+open|misbehaving|kaputt|acting\s+up|"
    r"(?:both|still)\s+(?:still\s+)?(?:out|down)|only\s+one\s+(?:is\s+)?working|"
    r"doors?\s+stuck|one\s+(?:working\s+)?(?:elevator|lift)|"
    r"down\s+to\s+one|only\s+one\s+(?:working\s+)?(?:elevator|lift)|"
    r"reduced\s+service|malfunction(?:ing)?|"
    r"clunk(?:ed|ing)?|bang(?:ed|ing)?|bounce[sd]?|jolt(?:ed|ing)?|shake[sn]?|shook|"
    r"rough\s+ride|door\s+(?:opened|opening|opens)\s+(?:slow(?:ly)?|in\s+slo-?mo)|slow\s+door"
    r")\b",
    re.IGNORECASE,
)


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


def now_iso() -> str:
    return datetime.now(tz=timezone.utc).isoformat()


def _parse_iso(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except Exception:
        return None


def _proof_message_text(inc: Incident) -> str:
    refs = [ref.strip() for ref in (inc.proof_refs or "").split(",") if ref.strip()]
    if not refs:
        return ""
    try:
        with get_session() as session:
            rows = session.scalars(select(RawMessage).where(RawMessage.message_id.in_(refs))).all()
    except Exception:
        return ""
    return " ".join(" ".join((row.text or "").split()) for row in rows if row.text)


def _elevator_complaint_text(inc: Incident) -> str:
    return " ".join(
        part
        for part in (
            inc.title or "",
            inc.summary or "",
            _proof_message_text(inc),
        )
        if part
    )


def _classifier_says_actionable_elevator(inc: Incident) -> bool | None:
    session = object_session(inc)
    from packages.incident import source_observation as observations
    if observations.required():
        return bool(session is not None and observations.filing_evidence(session, inc,
            max_age_hours=_env_int("AUTO_FILE_MAX_INCIDENT_AGE_HOURS",168)))
    if session is None:
        return None
    refs = [ref.strip() for ref in (inc.proof_refs or "").split(",") if ref.strip()]
    query = select(MessageDecision).where(
        MessageDecision.is_issue.is_(True),
        MessageDecision.category == "elevator",
        or_(
            MessageDecision.incident_id == inc.incident_id,
            MessageDecision.message_id.in_(refs or [""]),
        ),
    )
    decisions = list(session.scalars(query).all())
    if not decisions:
        if refs or session.scalar(select(MessageDecision.message_id).where(MessageDecision.incident_id == inc.incident_id).limit(1)):
            return False
        return None
    now = datetime.now(timezone.utc).timestamp()
    max_age_hours = _env_int("AUTO_FILE_MAX_INCIDENT_AGE_HOURS", 168)
    # A later observation of a working car contradicts an older total outage.
    # Preserve its history, but never file "both down" from that stale state.
    partial_after = 0
    if inc.asset == "elevator_both":
        from packages.incident.rules import PARTIAL_SERVICE
        for observation in decisions:
            raw_observation = session.get(RawMessage, observation.message_id)
            if raw_observation is None:
                continue
            if observation.event_type == "restore" or (observation.event_type == "status_update" and PARTIAL_SERVICE.search(raw_observation.text or "")):
                partial_after = max(partial_after, int(raw_observation.ts_epoch or 0))
    for row in decisions:
        try:
            if json.loads(row.final_json or "{}").get("historical_audit") is True:
                continue
        except (ValueError, TypeError, AttributeError):
            continue
        if (row.event_type or "new_issue") not in ACTIONABLE_ELEVATOR_EVENTS:
            continue
        raw = session.get(RawMessage, row.message_id)
        if raw is None:
            continue
        # A recent discussion must not make an old outage fresh again.
        if max_age_hours > 0 and (raw.ts_epoch is None or not 0 <= now - raw.ts_epoch <= max_age_hours * 3600):
            continue
        if partial_after and int(raw.ts_epoch or 0) <= partial_after:
            continue
        current_rules = classify_rules(raw.text or "")
        if current_rules.get("nonreport_reason") or current_rules.get("kind") == "restore" or current_rules.get("event_type") == "restore":
            continue
        if current_rules.get("is_issue") and current_rules.get("category") != "elevator":
            continue
        if (current_rules.get("is_issue") and current_rules.get("category") == "elevator"
                and current_rules.get("event_type") in ACTIONABLE_ELEVATOR_EVENTS):
            return True
        # The classifier resolves the topic and context, but the source must
        # still contain a concrete condition. Never qualify invented symptoms
        # merely because they appear in a model summary or confidence score.
        if (ELEVATOR_ACTIONABLE_COMPLAINT_RE.search(raw.text or "")
                or CONTEXTUAL_CONFIRMED_OUTAGE.search(declarative_elevator_text(raw.text or ""))):
            return True
    return False


def incident_is_auto_eligible(inc: Incident) -> bool:
    if not _env_bool("AUTO_FILE_ENABLED", False):
        return False
    if _env_bool("AUTO_FILE_ELEVATOR_ONLY", True) and inc.category != "elevator":
        return False
    if inc.category == "elevator":
        classified_actionable = _classifier_says_actionable_elevator(inc)
        if classified_actionable is False:
            return False
        if classified_actionable is None:
            complaint_text = _elevator_complaint_text(inc)
            if not ELEVATOR_ACTIONABLE_COMPLAINT_RE.search(complaint_text):
                return False
    if inc.status == "closed":
        return False

    max_age_hours = _env_int("AUTO_FILE_MAX_INCIDENT_AGE_HOURS", 168)
    if max_age_hours > 0 and inc.last_ts_epoch:
        cutoff = datetime.now(tz=timezone.utc) - timedelta(hours=max_age_hours)
        if int(inc.last_ts_epoch) < int(cutoff.timestamp()):
            return False

    min_confidence = _env_int("AUTO_FILE_MIN_CONFIDENCE", 60)
    if int(inc.confidence or 0) < min_confidence:
        return False

    if _env_bool("AUTO_FILE_SKIP_NEEDS_REVIEW", False) and bool(inc.needs_review):
        from packages.incident import source_observation as observations
        # A current checked source can resolve an older ambiguous report.
        # Strict-mode eligibility already checks that exact source's review.
        if not observations.required():
            return False

    min_witnesses = _env_int("AUTO_FILE_MIN_WITNESSES", 1)
    min_reports = _env_int("AUTO_FILE_MIN_REPORTS", 1)
    return int(inc.witness_count or 0) >= min_witnesses or int(inc.report_count or 0) >= min_reports or int(inc.severity or 0) >= 5


def _dedupe_key(inc: Incident) -> str:
    return f"311:{inc.incident_id}"


def _job_filing_identity(job: FilingJob) -> FilingIdentity | None:
    return filing_identity(job.complaint_type, job.form_target, job.payload_json)


def _equivalent_job_blocks_filing(
    job: FilingJob,
    *,
    has_event_identity: bool,
    now: datetime,
) -> bool:
    if job.state in EQUIVALENT_JOB_STATES - {"submitted"}:
        return True
    if job.state != "submitted":
        return False

    # A matched source or dated observation identifies the filed event,
    # even if a weekly export reaches the system days later.
    if has_event_identity:
        return True

    duplicate_window_minutes = _env_int("AUTO_FILE_EQUIVALENT_DUPLICATE_MINUTES", 180)
    if duplicate_window_minutes <= 0:
        return True
    submitted_at = _parse_iso(job.completed_at) or _parse_iso(job.updated_at) or _parse_iso(job.created_at)
    if submitted_at is None:
        return True
    return submitted_at >= now - timedelta(minutes=duplicate_window_minutes)


def _find_equivalent_filing_job(
    session,
    signature: FilingIdentity | None,
    *,
    states: frozenset[str],
    exclude: FilingJob | None = None,
) -> FilingJob | None:
    if signature is None:
        return None
    candidates = [
        row
        for row in session.new
        if isinstance(row, FilingJob) and row.state in states
    ]
    candidates.extend(session.scalars(select(FilingJob).where(FilingJob.state.in_(states))).all())

    seen: set[tuple[str, object]] = set()
    now = datetime.now(tz=timezone.utc)
    for candidate in candidates:
        if candidate is exclude:
            continue
        identity = ("job", candidate.job_id) if candidate.job_id is not None else ("object", id(candidate))
        if identity in seen:
            continue
        seen.add(identity)
        prior = _job_filing_identity(candidate)
        if prior is None or not signature.matches(prior):
            continue
        same_primary = bool(signature.primary and signature.primary == prior.primary)
        if _equivalent_job_blocks_filing(candidate, has_event_identity=signature.observed is not None or same_primary, now=now):
            return candidate
    return None


def _append_job_note(existing: str | None, note: str) -> str:
    return f"{existing} | {note}"[:2000] if existing else note


def _payload_sha256(job: FilingJob) -> str:
    return hashlib.sha256((job.payload_json or "{}").encode("utf-8")).hexdigest()


def _set_job_hash_note(job: FilingJob, prefix: str, digest: str) -> None:
    hash_note = f"{prefix}{digest}"
    parts = [
        part
        for part in (job.notes or "").split(" | ")
        if part and not part.startswith(prefix)
    ]
    existing_notes = " | ".join(parts)
    available = max(0, 2000 - len(hash_note) - 3)
    job.notes = f"{existing_notes[:available]} | {hash_note}" if existing_notes else hash_note


def _payload_hash_from_notes(job: FilingJob, prefix: str) -> str:
    for part in reversed((job.notes or "").split(" | ")):
        if part.startswith(prefix):
            return part.removeprefix(prefix).strip()
    return ""


def filing_job_preview(job: FilingJob) -> dict[str, object]:
    try:
        payload = json.loads(job.payload_json or "{}")
    except (TypeError, ValueError):
        payload = {}
    incident = payload.get("incident") if isinstance(payload, dict) else {}
    return {
        "job_id": job.job_id,
        "incident_id": job.incident_id,
        "state": job.state,
        "complaint_type": job.complaint_type,
        "form_target": job.form_target,
        "description": payload.get("description") if isinstance(payload, dict) else "",
        "incident": incident if isinstance(incident, dict) else {},
        "payload_sha256": _payload_sha256(job),
    }


def _approval_payload_sha256(job: FilingJob) -> str:
    return _payload_hash_from_notes(job, APPROVAL_HASH_PREFIX)


def _claimed_payload_sha256(job: FilingJob) -> str:
    return _payload_hash_from_notes(job, CLAIM_HASH_PREFIX) or _approval_payload_sha256(job)


def claimed_filing_job_is_current(session, job: FilingJob) -> bool:
    if job.state != "claimed" or _claimed_payload_sha256(job) != _payload_sha256(job):
        return False
    return _filing_payload_is_current(session, job)


def live_source_hold(session, payload: dict) -> str | None:
    """An unresolved local source cannot corroborate or clear an active outage."""
    from packages.incident import source_observation as observations
    if not observations.required():
        return None
    evidence = payload.get("source_evidence") or {}
    raw = session.get(RawMessage, evidence["message_id"]) if evidence.get("message_id") else None
    age = datetime.now(timezone.utc).timestamp() - raw.ts_epoch if raw and raw.ts_epoch else None
    if (age is None or not 0 <= age <= 86400 or not observations.source_can_file(raw)
            or evidence.get("source_sha256") != observations.source_hash(raw.text or "")):
        return "unverified or stale filing source"
    since = raw.ts_epoch // 60 * 60
    later = session.execute(
        select(RawMessage, MessageDecision)
        .outerjoin(MessageDecision, MessageDecision.message_id == RawMessage.message_id)
        .where(observations.filing_source_scope(raw), RawMessage.message_id != raw.message_id,
               RawMessage.ts_epoch >= since)
    )
    for other, decision in later:
        if decision is None or decision.chosen_source in {"source_observation_pending", "incomplete_capture"}:
            return "newer or same-minute tenant evidence awaiting review"
        try:
            final = json.loads(decision.final_json or "{}")
        except (TypeError, ValueError):
            return "newer or same-minute tenant evidence awaiting review"
        if not isinstance(final, dict) or final.get("source_review_pending"):
            return "newer or same-minute tenant evidence awaiting review"
        if (decision.category == "elevator" and not final.get("alias_of")
                and observations.from_decision(decision, other) is None):
            return "newer or same-minute tenant evidence awaiting review"
    return None


class PendingSourceReview(ValueError):
    """The draft is current but a newer tenant message still needs review."""


def assisted_preview_payload(session, job_id: int) -> dict:
    """Only a currently eligible, source-bound, known pre-submit job may be rehearsed."""
    job = session.get(FilingJob, job_id)
    eligible_state = job and (
        (job.state in {"pending", OWNER_REVIEW_READY} and job.attempts == 0)
        or (job.state == "blocked_portal" and job.last_error and "final submit armed" not in (job.notes or ""))
        or (job.state == "awaiting_human_verification" and
            "no final submission click occurred" in (job.notes or "") and "final submit armed" not in (job.notes or ""))
    )
    if not eligible_state or job.claimed_at or job.completed_at or not _filing_payload_is_current(session, job):
        raise ValueError("A current pending or explicit pre-submit adapter hold is required")
    if _find_equivalent_filing_job(session, _job_filing_identity(job),
                                   states=CLAIM_BLOCKING_EQUIVALENT_JOB_STATES, exclude=job):
        raise ValueError("Another filing owns this evidence")
    payload = json.loads(job.payload_json)
    from packages.incident import source_observation as observations
    hold = live_source_hold(session, payload)
    if hold == "newer or same-minute tenant evidence awaiting review":
        raise PendingSourceReview("Preview requires current, verified tenant evidence")
    if not observations.required() or hold:
        raise ValueError("Preview requires current, verified tenant evidence")
    return payload


def _filing_payload_is_current(session, job: FilingJob) -> bool:
    incident = session.get(Incident, job.incident_id) if job.incident_id else None
    if incident is None or not incident_is_auto_eligible(incident):
        return False
    if session.scalar(select(ServiceRequestCase).where(ServiceRequestCase.incident_id == incident.incident_id)) is not None:
        return False
    from packages.incident import source_observation as observations
    if observations.required():
        try:
            claimed = json.loads(job.payload_json or '{}')
            preferred = claimed['source_evidence']['message_id']
        except (ValueError, KeyError, TypeError):
            return False
        draft = build_filing_draft(incident, preferred_message_id=preferred)
        if draft is None:
            return False
        current = draft.payload
        # Witness counts and extra proof references do not change the form.
        # Every claim, source binding, address, date and routing field still must
        # match. The persisted claimed payload itself remains hash-fenced.
        def material(payload):
            value = dict(payload)
            value['incident'] = {k:v for k,v in (value.get('incident') or {}).items()
                                 if k not in {'witness_count','report_count','proof_refs','severity'}}
            return value
        return (job.complaint_type==draft.complaint_type and job.form_target==draft.form_target
                and material(claimed)==material(current))
    draft = build_filing_draft(incident)
    return bool(
        draft is not None
        and job.complaint_type == draft.complaint_type
        and job.form_target == draft.form_target
        and job.payload_json == draft.payload_json()
    )


def approve_filing_job(
    session,
    job_id: int,
    *,
    expected_payload_sha256: str,
    approval_phrase: str,
) -> FilingJob:
    if approval_phrase != FILING_APPROVAL_PHRASE:
        raise ValueError("The exact filing approval phrase is required")
    job = session.get(FilingJob, job_id)
    if job is None:
        raise ValueError(f"Filing job {job_id} does not exist")
    if job.state not in {"awaiting_approval", "failed"}:
        raise ValueError(f"Filing job {job_id} cannot be approved from state {job.state}")
    current_payload_sha256 = _payload_sha256(job)
    if expected_payload_sha256 != current_payload_sha256:
        raise ValueError("The filing preview changed; review the current payload before approving")
    incident = session.get(Incident, job.incident_id) if job.incident_id else None
    if incident is None or not incident_is_auto_eligible(incident):
        raise ValueError("The filing incident is no longer eligible")
    _set_job_hash_note(job, APPROVAL_HASH_PREFIX, current_payload_sha256)
    job.state = "approved"
    job.claimed_at = None
    job.last_error = None
    job.updated_at = now_iso()
    return job


def _equivalent_job_note(job: FilingJob) -> str:
    reference = str(job.job_id) if job.job_id is not None else job.dedupe_key
    return f"auto-skipped equivalent 311 filing job {reference} ({job.dedupe_key})"


def skip_if_already_owned(session, job: FilingJob) -> bool:
    prior = _find_equivalent_filing_job(session, _job_filing_identity(job),
                                        states=CLAIM_BLOCKING_EQUIVALENT_JOB_STATES, exclude=job)
    if prior is None:
        return False
    job.state = "skipped"
    job.claimed_at = None
    job.updated_at = now_iso()
    job.notes = _append_job_note(job.notes, _equivalent_job_note(prior))
    return True


def try_filing_lock(session) -> bool:
    """Serialize claim and final-evidence decisions across processes in PostgreSQL."""
    return (session.get_bind().dialect.name != "postgresql"
            or session.scalar(text("SELECT pg_try_advisory_xact_lock(4550311)")) is True)


def _exhausted_failure(job: FilingJob) -> bool:
    return job.state == "failed" and int(job.attempts or 0) >= max(1, _env_int("AUTO_FILE_MAX_PORTAL_ATTEMPTS", 3))


def _retire_ineligible_job(job: FilingJob) -> bool:
    if job.state not in PRE_SUBMISSION_JOB_STATES or _exhausted_failure(job):
        return False
    job.state = "skipped"
    job.claimed_at = None
    job.updated_at = now_iso()
    note = "auto-skipped because incident is no longer auto-eligible"
    if note not in (job.notes or ""):
        job.notes = _append_job_note(job.notes, note)
    return True


def retire_ineligible_filing_jobs(session, *, incident_ids: Collection[str] | None = None) -> int:
    query = select(FilingJob).where(FilingJob.state.in_(PRE_SUBMISSION_JOB_STATES))
    if incident_ids is not None:
        query = query.where(FilingJob.incident_id.in_(incident_ids))
    # Retirement must never overwrite a concurrently committed submitting fence.
    jobs = session.scalars(query.with_for_update(skip_locked=True).execution_options(populate_existing=True)).all()
    retired = 0
    for job in jobs:
        incident = session.get(Incident, job.incident_id) if job.incident_id else None
        if incident is None or not incident_is_auto_eligible(incident):
            retired += int(_retire_ineligible_job(job))
    return retired


def _unattempted_destination(session) -> str:
    if _env_bool("NYC311_PHONE_REVIEW_FIRST", False):
        session.info["notify_owner_after_commit"] = True
        return OWNER_REVIEW_READY
    return "pending"


def _refresh_filing_job_draft(job: FilingJob, inc: Incident, draft, payload_json: str) -> FilingJob:
    if job.state not in REFRESHABLE_JOB_STATES or _exhausted_failure(job):
        return job
    changed = any(
        (
            job.complaint_type != draft.complaint_type,
            job.form_target != draft.form_target,
            job.payload_json != payload_json,
        )
    )
    if not changed:
        return job

    job.priority = max(1, 100 - int(inc.severity or 0) * 10)
    job.filing_channel = "portal_playwright"
    job.complaint_type = draft.complaint_type
    job.form_target = draft.form_target
    job.payload_json = payload_json
    job.notes = draft.description[:2000]
    job.state = "pending"
    job.claimed_at = None
    job.last_error = None
    job.updated_at = now_iso()
    return job


def recover_cancelled_filing_job(session, job: FilingJob) -> str:
    """Recover a known pre-submit cancellation without reviving uncertain work."""
    if job.state != "claimed":
        return job.state
    incident = session.get(Incident, job.incident_id) if job.incident_id else None
    if incident is None or not incident_is_auto_eligible(incident):
        _retire_ineligible_job(job)
        return job.state
    existing_case = session.scalar(select(ServiceRequestCase).where(ServiceRequestCase.incident_id == incident.incident_id))
    if existing_case is not None:
        _skip_job_with_existing_receipt(job, existing_case)
        return job.state
    draft = build_filing_draft(incident)
    if draft is None:
        job.state = "skipped"
        job.claimed_at = None
        job.updated_at = now_iso()
        job.notes = _append_job_note(job.notes, "auto-skipped because no current filing draft is available")
        return job.state
    # A newer corroborating report changes the bound payload but does not
    # invalidate the complaint. Keep retrying that same job, not a new filing.
    job.state = "pending"
    _refresh_filing_job_draft(job, incident, draft, draft.payload_json())
    job.claimed_at = None
    job.updated_at = now_iso()
    job.last_error = None
    job.notes = _append_job_note(job.notes, "cancelled at portal review; refreshed current eligible draft")
    max_attempts = max(1, _env_int("AUTO_FILE_MAX_PORTAL_ATTEMPTS", 3))
    if int(job.attempts or 0) >= max_attempts:
        job.state = "failed"
        job.last_error = "Portal review changed before submission; automatic attempt limit reached"
    return job.state


def _skip_job_with_existing_receipt(job: FilingJob, case: ServiceRequestCase) -> None:
    job.state = "skipped"
    job.claimed_at = None
    job.last_error = None
    job.updated_at = now_iso()
    job.notes = _append_job_note(job.notes, f"auto-skipped because incident already has service request {case.service_request_number}")


def _new_live_report_can_reopen_skipped_job(session, job: FilingJob, inc: Incident, message_id: str | None) -> bool:
    """Only new live evidence can reopen a known, never-attempted retirement."""
    if job.state != "skipped" or int(job.attempts or 0) != 0 or job.completed_at or job.claimed_at or not message_id:
        return False
    notes = job.notes or ""
    if not any(reason in notes for reason in (
        "auto-skipped because incident is no longer auto-eligible",
        "Safety correction: false-positive elevator outage",
    )):
        return False
    raw = session.get(RawMessage, message_id)
    decision = session.get(MessageDecision, message_id)
    retired_at = _parse_iso(job.updated_at)
    now = datetime.now(tz=timezone.utc).timestamp()
    if (raw is None or raw.source not in {"whatsapp_web", "tasker"}
            or raw.ts_epoch is None or retired_at is None
            or not retired_at.timestamp() < int(raw.ts_epoch) <= now
            or now - int(raw.ts_epoch) > 86400):
        return False
    if (decision is None or decision.incident_id != inc.incident_id
            or not decision.is_issue or decision.category != "elevator"):
        return False
    return decision.event_type in ACTIONABLE_ELEVATOR_EVENTS or (
        decision.event_type == "status_update"
        and bool(ELEVATOR_ACTIONABLE_COMPLAINT_RE.search(raw.text or ""))
    )


def ensure_filing_job_for_incident(session, inc: Incident, *, trigger_message_id: str | None = None) -> FilingJob | None:
    dedupe_key = _dedupe_key(inc)
    pending_job = None
    for row in session.new:
        if isinstance(row, FilingJob) and row.dedupe_key == dedupe_key:
            pending_job = row
            break

    existing_job = pending_job or session.scalar(
        select(FilingJob).where(FilingJob.dedupe_key == dedupe_key)
        .with_for_update().execution_options(populate_existing=True)
    )
    if not incident_is_auto_eligible(inc):
        if existing_job is not None:
            _retire_ineligible_job(existing_job)
        return None
    reopen = bool(existing_job and _new_live_report_can_reopen_skipped_job(session, existing_job, inc, trigger_message_id))
    if existing_job and existing_job.state not in REFRESHABLE_JOB_STATES and not reopen:
        return existing_job

    existing_case = session.scalar(select(ServiceRequestCase).where(ServiceRequestCase.incident_id == inc.incident_id))
    if existing_case:
        return None

    draft = build_filing_draft(inc)
    if not draft:
        return None

    payload_json = draft.payload_json()
    if existing_job is not None:
        if reopen:
            equivalent_job = _find_equivalent_filing_job(
                session, filing_identity(draft.complaint_type, draft.form_target, payload_json),
                states=EQUIVALENT_JOB_STATES, exclude=existing_job,
            )
            if equivalent_job is not None:
                return existing_job
            prior_notes = existing_job.notes
            existing_job.state = "pending"
            _refresh_filing_job_draft(existing_job, inc, draft, payload_json)
            existing_job.state = _unattempted_destination(session)
            existing_job.updated_at = now_iso()
            existing_job.notes = _append_job_note(
                f"reopened for newer live report {trigger_message_id}; prior skip retained: {prior_notes or ''}",
                f"current draft: {draft.description}",
            )
            return existing_job
        return _refresh_filing_job_draft(existing_job, inc, draft, payload_json)

    equivalent_job = _find_equivalent_filing_job(
        session,
        filing_identity(draft.complaint_type, draft.form_target, payload_json),
        states=EQUIVALENT_JOB_STATES,
    )
    created_at = now_iso()
    if equivalent_job is not None:
        job = FilingJob(
            dedupe_key=dedupe_key,
            incident_id=inc.incident_id,
            job_type="nyc311_file",
            state="skipped",
            priority=max(1, 100 - int(inc.severity or 0) * 10),
            filing_channel="portal_playwright",
            complaint_type=draft.complaint_type,
            form_target=draft.form_target,
            payload_json=payload_json,
            notes=_append_job_note(draft.description[:1800], _equivalent_job_note(equivalent_job)),
            attempts=0,
            created_at=created_at,
            updated_at=created_at,
        )
        session.add(job)
        return job

    job = FilingJob(
        dedupe_key=dedupe_key,
        incident_id=inc.incident_id,
        job_type="nyc311_file",
        state=_unattempted_destination(session),
        priority=max(1, 100 - int(inc.severity or 0) * 10),
        filing_channel="portal_playwright",
        complaint_type=draft.complaint_type,
        form_target=draft.form_target,
        payload_json=payload_json,
        notes=draft.description[:2000],
        attempts=0,
        created_at=created_at,
        updated_at=created_at,
    )
    session.add(job)
    return job


def ensure_filing_jobs(session) -> list[FilingJob]:
    repair_unbounded_elevator_restore_attachments(session)
    dedupe_open_elevator_continuations(session)
    close_superseded_open_elevator_incidents(session)
    retire_ineligible_filing_jobs(session)
    incidents = session.scalars(select(Incident).where(Incident.status != "closed").order_by(Incident.last_ts_epoch.desc().nullslast())).all()
    jobs = []
    for inc in incidents:
        job = ensure_filing_job_for_incident(session, inc)
        if job:
            jobs.append(job)
    return jobs


def claim_next_job(
    session,
    *,
    incident_ids: Collection[str] | None = None,
    incident_validator: Callable[[object, Incident], bool] | None = None,
) -> tuple[FilingJob | None, int]:
    if incident_ids is not None and not incident_ids:
        return None, 0
    if not try_filing_lock(session):
        return None, 0

    def scoped(query):
        if incident_ids is not None:
            query = query.where(FilingJob.incident_id.in_(incident_ids))
        return query.with_for_update(skip_locked=True).execution_options(populate_existing=True)

    skipped = retire_ineligible_filing_jobs(session, incident_ids=incident_ids)
    if skipped:
        session.flush()
    legacy_rows = session.scalars(
        scoped(select(FilingJob).where(FilingJob.state.in_(("awaiting_approval", "approved"))))
    ).all()
    for row in legacy_rows:
        row.state = "pending"
        row.claimed_at = None
        row.updated_at = now_iso()
        note = "migrated from per-case approval to automatic filing"
        if note not in (row.notes or ""):
            row.notes = _append_job_note(row.notes, note)

    # The old adapter stopped before entering complaint data and recorded
    # this exact reason. Never reopen a failed, uncertain or previously armed job.
    from packages.nyc311.form_contract import RETIRED_APPROVAL_HOLDS
    former_holds = session.scalars(scoped(select(FilingJob).where(
        FilingJob.state == "blocked_portal", FilingJob.last_error.in_(RETIRED_APPROVAL_HOLDS),
        FilingJob.attempts.in_((0, 1)), FilingJob.claimed_at.is_(None), FilingJob.completed_at.is_(None),
    ))).all()
    for held in former_holds:
        try:
            assisted_preview_payload(session, held.job_id)
        except ValueError:
            continue
        held.state = "pending"
        held.attempts = 0
        held.last_error = None
        held.updated_at = now_iso()
        held.notes = _append_job_note(held.notes, "restored a verified pre-submit form hold")
    if former_holds:
        session.flush()

    stale_after_min = _env_int("CLAIM_STALE_MINUTES", 30)
    requeued = False
    if stale_after_min > 0:
        cutoff = datetime.now(tz=timezone.utc) - timedelta(minutes=stale_after_min)
        claimed_rows = session.scalars(scoped(select(FilingJob).where(FilingJob.state == "claimed"))).all()
        for row in claimed_rows:
            claimed_at = _parse_iso(row.claimed_at) or _parse_iso(row.updated_at) or _parse_iso(row.created_at)
            if claimed_at and claimed_at <= cutoff:
                row.state = "pending"
                row.claimed_at = None
                row.updated_at = now_iso()
                note = "auto-requeued because a claimed job went stale"
                row.notes = _append_job_note(row.notes, note)
                requeued = True
    if requeued or legacy_rows:
        session.flush()

    rows = session.scalars(
        scoped(select(FilingJob)
        .where(FilingJob.state.in_(("pending", "failed")))
        .order_by(FilingJob.priority.asc(), FilingJob.created_at.asc())
        )
    ).all()
    max_attempts = max(1, _env_int("AUTO_FILE_MAX_PORTAL_ATTEMPTS", 3))
    for row in rows:
        if int(row.attempts or 0) >= max_attempts:
            if row.state == "pending":
                row.state = "failed"
                row.updated_at = now_iso()
                row.last_error = row.last_error or "Automatic portal attempt limit reached; inspect before retrying"
            continue
        incident = session.get(Incident, row.incident_id) if row.incident_id else None
        if incident is None or not incident_is_auto_eligible(incident):
            row.state = "skipped"
            row.updated_at = now_iso()
            note = "auto-skipped because incident is no longer auto-eligible"
            row.notes = _append_job_note(row.notes, note)
            skipped += 1
            continue
        # A runner-specific scope is a filter, not a reason to retire work
        # another authorized runner can still evaluate under its own policy.
        if incident_validator is not None and not incident_validator(session, incident):
            continue
        existing_case = session.scalar(select(ServiceRequestCase).where(ServiceRequestCase.incident_id == incident.incident_id))
        if existing_case is not None:
            _skip_job_with_existing_receipt(row, existing_case)
            skipped += 1
            continue
        draft = build_filing_draft(incident)
        if draft is None:
            row.state = "skipped"
            row.updated_at = now_iso()
            row.notes = _append_job_note(row.notes, "auto-skipped because no current filing draft is available")
            skipped += 1
            continue
        _refresh_filing_job_draft(row, incident, draft, draft.payload_json())
        hold = live_source_hold(session, draft.payload)
        if hold:
            row.last_error = "Filing source hold: " + hold
            continue
        if (row.last_error or "").startswith("Filing source hold: "):
            row.last_error = None
        if skip_if_already_owned(session, row):
            skipped += 1
            continue
        if not row.attempts and _unattempted_destination(session) == OWNER_REVIEW_READY:
            row.state = OWNER_REVIEW_READY
            row.updated_at = now_iso()
            continue
        row.state = "claimed"
        row.claimed_at = now_iso()
        row.updated_at = now_iso()
        row.attempts = int(row.attempts or 0) + 1
        _set_job_hash_note(row, CLAIM_HASH_PREFIX, _payload_sha256(row))
        return row, skipped
    return None, skipped
