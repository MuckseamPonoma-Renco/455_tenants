"""Owner access to one source-bound filing. The filing job remains the only queue."""

from datetime import datetime, timezone
import hashlib
import hmac
import json
import os
import re
from pathlib import Path
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

from sqlalchemy import select

from packages.db import FilingJob, ServiceRequestCase
from packages.nyc311 import owner_history
from packages.nyc311.planner import (
    OWNER_REVIEW_READY,
    PendingSourceReview,
    _filing_payload_is_current,
    _payload_sha256,
    assisted_preview_payload,
    live_source_hold,
    try_filing_lock,
)
from packages.timeutil import parse_ts_to_epoch


def directory():
    return Path(
        os.getenv("NYC311_HANDOFF_DIR")
        or Path.home() / ".local/state/tenant-issue-os/nyc311-handoffs"
    )


def deadline(job):
    if owner_history.is_history(job):
        return owner_history.deadline(job)
    try:
        stamp = parse_ts_to_epoch(json.loads(job.payload_json)["incident"]["start_ts"])
        hours = int(os.getenv("AUTO_FILE_MAX_INCIDENT_AGE_HOURS", "24"))
    except (KeyError, TypeError, ValueError):
        return None
    return (
        stamp + min(24, hours if hours > 0 else 24) * 3600
        if stamp is not None
        else None
    )


def token(job):
    # This credential only signs narrowly scoped links; it never leaves the Mac.
    key = os.getenv("MOBILE_FILER_TOKEN", "").strip()
    if len(key) < 32:
        raise ValueError(
            "A dedicated mobile filing key is required for verification links"
        )
    msg = f"nyc311-owner-review-v1|{job.job_id}|{_payload_sha256(job)}|{deadline(job)}"
    return hmac.new(key.encode(), msg.encode(), hashlib.sha256).hexdigest()


def link(job):
    origin = urlsplit(os.getenv("PUBLIC_BASE_URL", ""))
    if (
        origin.scheme != "https"
        or not origin.hostname
        or origin.username
        or origin.password
    ):
        raise ValueError("HTTPS public origin is required for a verification link")
    # Fragments are not sent in an HTTP request or a link-preview GET.
    return f"https://{origin.netloc}/operator/311#{job.job_id}.{token(job)}"


def owned_job(session, job_id, proof, *, lock=False):
    query = select(FilingJob).where(FilingJob.job_id == job_id)
    job = session.scalar(query.with_for_update() if lock else query)
    if job is None or not proof or not hmac.compare_digest(token(job), proof):
        raise ValueError("This verification link is invalid")
    return job


def actionable(session, job, now):
    if owner_history.is_history(job) and job.state == owner_history.READY:
        return owner_history.validate(session, job, now)
    end = deadline(job)
    if (
        job.state not in ("awaiting_human_verification", OWNER_REVIEW_READY)
        or job.completed_at
        or not end
        or now >= end
        or "final submit armed" in (job.notes or "")
        or (job.state == "awaiting_human_verification" and "no final submission click occurred" not in (job.notes or ""))
    ):
        raise ValueError("This filing is no longer waiting for verification")
    return assisted_preview_payload(session, job.job_id)


def source_still_supports(session, job, now):
    if owner_history.is_history(job):
        try:
            owner_history.validate(session, job, now)
        except ValueError:
            return False
        return True
    return _filing_payload_is_current(session, job) and not live_source_hold(
        session, json.loads(job.payload_json)
    )


def view(session, job, now):
    end = deadline(job)
    if not end or now > end + 7 * 86400:
        raise ValueError("This verification link has expired")
    base = {
        "state": job.state,
        "expires": datetime.fromtimestamp(end, timezone.utc).isoformat(),
        "can_open": False,
        "owner_filing": False,
        "can_file": False,
        "mac_available": not owner_history.is_history(job),
    }
    if job.state == "submitted":
        base["receipt_observed"] = json.loads(job.payload_json or "{}").get("incident", {}).get("start_ts")
        base["receipt"] = session.scalar(
            select(ServiceRequestCase.service_request_number).where(
                ServiceRequestCase.filing_job_id == job.job_id
            )
        )
        return base
    if owner_started(job) and job.state in ("submitting", "submission_unknown"):
        from packages.nyc311.phone_browser import resume_revision, tag

        payload = json.loads(job.payload_json)
        safari_tab = tag(job, "Safari tab")
        revision = resume_revision(job, now)
        base.update(
            owner_filing=True,
            safari_filing=bool(safari_tab),
            safari_resume_revision=revision if revision and source_still_supports(session, job, now) else None,
            safari_review_ready=bool(safari_tab and tag(job, "Safari review ready") == safari_tab),
            phone_receipt_pending=bool(tag(job, "Safari city receipt")),
            can_file=job.state == "submitting"
            and not safari_tab
            and now < end
            and source_still_supports(session, job, now),
        )
    else:
        try:
            payload = actionable(session, job, now)
        except PendingSourceReview:
            return {**base, "pending_source_review": True}
        except ValueError:
            return base
        base["can_open"] = True
    return dict(
        base,
        description=payload["description"],
        observed=payload["incident"]["start_ts"],
        address=payload["building"]["full_address"],
    )


def owner_started(job):
    match = re.search(
        r"(?:^| \| )owner filing started=(\d+) ([0-9a-f]{64})(?: \||$)", job.notes or ""
    )
    return int(match[1]) if match and match[2] == _payload_sha256(job) else None


def phone_queue(session, now):
    """Recover current owner handoffs from the filing queue when the phone icon opens."""
    jobs = session.scalars(
        select(FilingJob)
        .where(
            FilingJob.filing_channel.in_(
                ("portal_playwright", "portal_playwright_pilot", owner_history.CHANNEL)
            ),
            FilingJob.state.in_(
                (
                    "awaiting_human_verification",
                    OWNER_REVIEW_READY,
                    owner_history.READY,
                    "submitting",
                    "submission_unknown",
                )
            ),
        )
        .order_by(FilingJob.job_id)
    )
    work = []
    pending = 0
    for job in jobs:
        if job.state not in (
            "awaiting_human_verification",
            OWNER_REVIEW_READY,
            owner_history.READY,
        ) and not owner_started(job):
            continue
        try:
            info = view(session, job, now)
        except ValueError:
            continue
        if info.get("pending_source_review"):
            pending += 1
        if info["can_open"] or info["owner_filing"]:
            work.append(
                {
                    "url": f"/operator/311#{job.job_id}.{token(job)}",
                    "description": info["description"],
                    "observed": info["observed"],
                }
            )
    work.sort(key=lambda item: parse_ts_to_epoch(item["observed"]) or 0, reverse=True)
    result = {"items": work}
    if pending:
        result["pending_source_reviews"] = pending
    return result


def phone_work(session, now):
    return phone_queue(session, now)["items"]


def last_verified_phone_case(session):
    # Use the city's filing time: an old receipt may be recovered days later.
    row = session.execute(
        select(ServiceRequestCase.service_request_number, ServiceRequestCase.submitted_at)
        .join(FilingJob, ServiceRequestCase.filing_job_id == FilingJob.job_id)
        .where(
            ServiceRequestCase.source.in_(("owner_safari_receipt", "owner_phone_receipt")),
            FilingJob.state == "submitted",
        )
        .order_by(ServiceRequestCase.submitted_at.desc().nulls_last(), ServiceRequestCase.id.desc())
        .limit(1)
    ).first()
    if row is None:
        return {}
    return {"last_verified_case": row.service_request_number, "last_case_filed_at": row.submitted_at}


def reserve_for_phone(session, job, now):
    """The owner's explicit takeover fences the Mac before showing manual filing actions."""
    if not try_filing_lock(session):
        raise ValueError("Filing is busy. Refresh to check its status.")
    if owner_started(job) and job.state in ("submitting", "submission_unknown"):
        return
    actionable(session, job, now)
    from packages.nyc311.portal_worker import _append_note

    job.state = "submitting"
    job.updated_at = job.claimed_at = datetime.fromtimestamp(
        now, timezone.utc
    ).isoformat()
    job.notes = _append_note(
        job.notes, f"owner filing started={int(now)} {_payload_sha256(job)}"
    )
    job.last_error = None


def match_owner_receipt(job, number, lookup, now):
    """The owner supplies the issued SR. Check the city, place, subject and reservation window."""
    start = owner_started(job)
    end = deadline(job)
    if (
        not start
        or end is None
        or now > end + 7 * 86400
        or job.state not in ("submitting", "submission_unknown")
        or not lookup.found
        or lookup.service_request_number != number
    ):
        return None
    lines = [s.strip() for s in lookup.page_text.splitlines() if s.strip()]

    def entry(label):
        hits = [
            lines[i + 1] for i in range(len(lines) - 1) if lines[i].casefold() == label
        ]
        return hits[0] if len(hits) == 1 else ""

    norm = lambda s: " ".join(re.findall(r"[A-Z0-9]+", s.upper()))
    expected = json.loads(job.payload_json)["building"]["full_address"]
    if entry("problem").casefold() != "elevator" or norm(entry("sr address")) != norm(
        expected
    ):
        return None
    try:
        local = datetime.strptime(entry("date reported"), "%m/%d/%Y, %I:%M %p")
    except ValueError:
        return None
    for fold in (0, 1):
        reported = local.replace(
            tzinfo=ZoneInfo("America/New_York"), fold=fold
        ).timestamp()
        if int(start) // 60 * 60 <= reported <= min(now, end):
            return datetime.fromtimestamp(reported, timezone.utc).isoformat()
    return None
