"""Sanitized receipt/accounting snapshot; routine public probes never query the DB."""
from datetime import datetime, timedelta, timezone
import os
from pathlib import Path

from sqlalchemy import and_, func, select

from packages.automation_status import read_automation_status, write_automation_status
from packages.db import FilingJob, ServiceRequestCase
from packages.nyc311 import form_contract, reconciliation_review
from packages.nyc311.planner import OWNER_REVIEW_READY


def _path():
    return Path(os.environ.get("NYC311_FILING_HEALTH_PATH") or
                Path.home() / ".local/state/tenant-issue-os/nyc311-filing.json")


def snapshot(session):
    cap = max(1, int(os.environ.get("AUTO_FILE_MAX_PORTAL_ATTEMPTS", "3")))
    now = datetime.now(timezone.utc)
    overdue = (now - timedelta(minutes=30)).isoformat()
    state = FilingJob.state
    channels = FilingJob.filing_channel.in_(("portal_playwright", "portal_playwright_pilot"))
    def count(predicate):
        return func.count().filter(predicate)
    counts = dict(session.execute(select(
        count(state == "pending").label("pending"),
        count(state == "failed").label("failed"),
        count(and_(state == "failed", FilingJob.attempts >= cap)).label("exhausted"),
        count(state == "blocked_portal").label("blocked_adapter"),
        count(state == "awaiting_human_verification").label("needs_human"),
        count(state == OWNER_REVIEW_READY).label("ready_for_owner"),
        count(and_(state == "skipped",
                   FilingJob.last_error == "NYC311 requires human CAPTCHA verification before submission",
                   FilingJob.updated_at >= (now-timedelta(days=7)).isoformat())).label("verification_skipped_last_7d"),
        count(and_(state.in_(("pending", "claimed")), FilingJob.created_at < overdue)).label("overdue"),
    ).where(channels)).mappings().one())
    held = session.scalars(select(FilingJob).where(channels, state.in_(("submitting", "submission_unknown"))))
    counts.update(reconciliation_review.counts(session, held, now))
    counts["last_receipt_at"] = session.scalar(select(func.max(ServiceRequestCase.submitted_at)).join(
        FilingJob, FilingJob.job_id == ServiceRequestCase.filing_job_id
    ).where(FilingJob.filing_channel.in_(("portal_playwright", "portal_playwright_pilot")), FilingJob.state == "submitted"))
    # Only bounded category counts and a timestamp reach the public endpoint.
    if not counts["needs_human"] and not counts["ready_for_owner"]:
        counts["verification_alert"] = {"state":"idle"}
    return write_automation_status(_path(), **counts)


def public_status():
    data = read_automation_status(_path()) or {}
    adapter = form_contract.current()
    try:
        age = (datetime.now(timezone.utc) - datetime.fromisoformat(data["updated_at"])).total_seconds()
    except (KeyError, TypeError, ValueError):
        age = -1
    state = "observed"
    total = data.get("awaiting_reconciliation")
    reviewed = data.get("reviewed_unconfirmed", 0)
    valid_counts = type(total) is int and type(reviewed) is int and 0 <= reviewed <= total
    unresolved = total - reviewed if valid_counts else None
    if not valid_counts or not 0 <= age < max(1800, 2 * int(os.environ.get("AUTOMATION_FILING_IDLE_SECONDS", "900"))):
        state = "unverified"
    elif data.get("failed") or data.get("blocked_adapter") or data.get("overdue") or data.get("needs_human"):
        state = "filing_needs_attention"
    elif data.get("ready_for_owner") and (
        (data.get("verification_alert") or {}).get("state") in {"not_configured", "error"}
        or (data.get("verification_alert") or {}).get("delivery_errors")
    ):
        state = "phone_alert_failed"
    elif adapter["state"] != "entry_verified":
        state = "adapter_" + str(adapter["state"])
    elif unresolved:
        state = "reconciliation_required"
    elif reviewed:
        state = "reviewed_unconfirmed"
    return {"state": state, "has_error": state not in {"observed", "reviewed_unconfirmed"}, "adapter": adapter,
            "reviewed_unconfirmed": reviewed if valid_counts else None, "unreviewed_reconciliation": unresolved,
            **{k: data.get(k) for k in ("pending", "failed", "exhausted", "blocked_adapter", "overdue",
               "needs_human", "ready_for_owner", "awaiting_reconciliation", "submitting_in_progress", "last_receipt_at", "updated_at",
               "verification_skipped_last_7d", "verification_alert")}}
