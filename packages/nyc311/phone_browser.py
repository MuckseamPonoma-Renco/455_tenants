"""Own one ordinary city-browser tab, one possible final click, and its issued receipt."""

import json
import re
import time

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from packages.db import FilingJob, ServiceRequestCase, get_session
from packages.nyc311 import handoff, push_device
from packages.nyc311.drafts import source_supports_unknown_weather
from packages.nyc311.planner import now_iso, try_filing_lock
from packages.nyc311.portal import lookup_service_request_status
from packages.nyc311.tracker import (
    apply_portal_lookup_status,
    create_case_from_filing_job,
)


def tag(job, key):
    match = re.search(
        r"(?:^| \| )" + re.escape(key) + r"=([^ |]+)(?: \||$)", job.notes or ""
    )
    return match[1] if match else None


def remember(job, key, value):
    # Keep these markers at the beginning: the ordinary worker preserves the
    # beginning of the history when appending bounded diagnostic notes.
    job.notes = f"{key}={value} | " + (job.notes or "")
    job.updated_at = now_iso()


def in_this_tab(job, attempt):
    return bool(handoff.owner_started(job) and tag(job, "Safari tab") == attempt)


def resume_revision(job, now):
    owner = tag(job, "Safari tab")
    if (
        job.state != "submitting"
        or not owner
        or not handoff.owner_started(job)
        or job.completed_at
        or now >= (handoff.deadline(job) or 0)
        or tag(job, "Safari transferable tab") != owner
        or any(
            tag(job, key)
            for key in (
                "Safari entering review",
                "Safari review ready",
                "Safari final submit armed",
                "Safari city receipt",
            )
        )
    ):
        return None
    return push_device.digest(owner)


def authorize_pre_review_move(session, job, attempt, revision, now):
    """A paired tap creates a short-lived intent. The original tab still owns the draft."""
    if in_this_tab(job, attempt):
        return
    if not revision or resume_revision(job, now) != revision:
        raise ValueError(
            "The complaint has moved or reached Review. Reopen 311 Alerts for its status."
        )
    current(session, job, tag(job, "Safari tab"), now)
    with push_device.edit("safari-taps") as entries:
        entries[f"{job.job_id}:resume"] = {
            "key": push_device.digest(handoff.token(job) + attempt),
            "revision": revision,
            "expires": min(handoff.deadline(job), now + 300),
        }


def take_pre_review_tab(session, job, attempt, now):
    """Fence the old tab only once the new helper actually starts."""
    if in_this_tab(job, attempt):
        return True
    revision = resume_revision(job, now)
    if not revision:
        raise ValueError(
            "The complaint can no longer move. Check its original NYC311 tab."
        )
    entries = push_device.read(push_device.directory() / "safari-taps.json")
    intent = entries.get(f"{job.job_id}:resume", {})
    if (
        intent.get("expires", 0) <= now
        or intent.get("revision") != revision
        or intent.get("key") != push_device.digest(handoff.token(job) + attempt)
    ):
        return False
    if not try_filing_lock(session):
        raise ValueError("The filing queue is busy. Try again.")
    current(session, job, tag(job, "Safari tab"), now)
    remember(job, "Safari tab", attempt)
    remember(job, "Safari transferable tab", attempt)
    return True


def entering_review(session, job, attempt, now):
    current(session, job, attempt, now)
    if tag(job, "Safari entering review") != attempt:
        remember(job, "Safari entering review", attempt)


def register_tap(session, job, nonce, now):
    """A tap may launch Safari; fetching or previewing a link never reserves a complaint."""
    handoff.actionable(session, job, now)
    with push_device.edit("safari-taps") as entries:
        for key in list(entries):
            if entries[key]["expires"] <= now:
                del entries[key]
        entries[str(job.job_id)] = {
            "key": push_device.digest(handoff.token(job) + nonce),
            "expires": min(handoff.deadline(job), now + 300),
        }


def tap_is_current(job, nonce, now):
    entries = push_device.read(push_device.directory() / "safari-taps.json")
    entry = entries.get(str(job.job_id), {})
    return entry.get("expires", 0) > now and entry.get("key") == push_device.digest(
        handoff.token(job) + nonce
    )


def current(session, job, attempt, now):
    if (
        not in_this_tab(job, attempt)
        or job.state != "submitting"
        or now >= (handoff.deadline(job) or 0)
        or not handoff.source_still_supports(session, job, now)
    ):
        raise ValueError(
            "This complaint needs fresh evidence or receipt reconciliation."
        )


def begin(session, job, attempt, now, *, resumable=False):
    if not try_filing_lock(session):
        raise ValueError("The filing queue is busy. Try again.")
    if not in_this_tab(job, attempt):
        if handoff.owner_started(job):
            raise ValueError(
                "This complaint already belongs to another filing session."
            )
        handoff.reserve_for_phone(session, job, now)
        remember(job, "Safari tab", attempt)
        if resumable:
            remember(job, "Safari transferable tab", attempt)
    current(session, job, attempt, now)
    if any(tag(job, key) for key in ("Safari entering review", "Safari review ready",
                                     "Safari final submit armed", "Safari city receipt")):
        raise ValueError(
            "This complaint reached Review. Check its original NYC311 tab for a receipt."
        )
    payload = json.loads(job.payload_json)
    building = payload["building"]
    return {
        "description": payload["description"],
        "observed": payload["incident"]["start_ts"],
        "expires": handoff.deadline(job),
        "building": {k: building[k] for k in ("street_address", "borough", "zip")},
        "allow_weather_unknown": source_supports_unknown_weather(payload),
    }


def permit_one_click(session, job, attempt, now):
    if not try_filing_lock(session):
        raise ValueError("The filing queue is busy. Try again.")
    current(session, job, attempt, now)
    if tag(job, "Safari final submit armed"):
        raise ValueError(
            "This review already received its submission permission. Check for a city receipt."
        )
    remember(job, "Safari final submit armed", attempt)


def accept_summary(session, job, attempt, number, summary_id, now):
    if not in_this_tab(job, attempt):
        raise ValueError("This receipt belongs to a different filing session.")
    previous = tag(job, "Safari city receipt")
    reference = number + "/" + summary_id
    if previous and previous != reference:
        raise ValueError("A different city receipt already requires reconciliation.")
    if job.state == "submitted":
        if previous == reference or session.scalar(
            select(ServiceRequestCase.id).where(
                ServiceRequestCase.filing_job_id == job.job_id,
                ServiceRequestCase.service_request_number == number,
                ServiceRequestCase.source == "owner_phone_receipt",
            )
        ):
            return "submitted"
        raise ValueError("The verified receipt for this complaint differs.")
    if (
        job.state not in ("submitting", "submission_unknown")
        or now > (handoff.deadline(job) or 0) + 7 * 86400
    ):
        raise ValueError("This filing is outside its receipt reconciliation window.")
    if not previous:
        # The city can advance on human verification before our own button click.
        remember(job, "Safari city receipt", reference)
    job.state = "submission_unknown"
    job.last_error = "City-issued phone receipt awaiting independent lookup"
    return "verifying_receipt"


def reconcile(job_id):
    with get_session() as s:
        job = s.get(FilingJob, job_id)
        reference = tag(job, "Safari city receipt") if job else None
        if not reference or job.state != "submission_unknown":
            return
        number = reference.split("/", 1)[0]
    try:
        lookup = lookup_service_request_status(number, timeout_seconds=18)
    except Exception:
        # The original candidate stays in the DB. The daemon retries only the lookup.
        return
    with get_session() as s:
        job = s.scalar(
            select(FilingJob).where(FilingJob.job_id == job_id).with_for_update()
        )
        if (
            not job
            or job.state != "submission_unknown"
            or tag(job, "Safari city receipt") != reference
            or not try_filing_lock(s)
        ):
            return
        reported = handoff.match_owner_receipt(job, number, lookup, time.time())
        if not reported or s.scalar(
            select(ServiceRequestCase.id).where(
                (ServiceRequestCase.service_request_number == number)
                | (ServiceRequestCase.filing_job_id == job_id)
            )
        ):
            return
        case = create_case_from_filing_job(s, job=job, sr_number=number)
        if not apply_portal_lookup_status(case, lookup):
            s.rollback()
            return
        case.submitted_at, case.source = reported, "owner_safari_receipt"
        job.last_error = None
        try:
            s.commit()
        except IntegrityError:
            s.rollback()
            return
    from packages.worker_jobs import _safe_sync_sheets

    _safe_sync_sheets()


def reconcile_waiting():
    now = time.time()
    with get_session() as s:
        ids = [
            job.job_id
            for job in s.scalars(
                select(FilingJob).where(
                    FilingJob.state == "submission_unknown",
                    FilingJob.notes.like("%Safari city receipt=%"),
                )
            )
            if now <= (handoff.deadline(job) or 0) + 7 * 86400
        ]
    for job_id in ids:
        reconcile(job_id)
