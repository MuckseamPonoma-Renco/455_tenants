"""Sanitized receipt/accounting snapshot; routine public probes never query the DB."""
from datetime import datetime, timedelta, timezone
import os
from pathlib import Path

from sqlalchemy import and_, func, select

from packages.automation_status import read_automation_status, write_automation_status
from packages.db import FilingJob, ServiceRequestCase
from packages.nyc311 import form_contract


def _path():
    return Path(os.environ.get("NYC311_FILING_HEALTH_PATH") or
                Path.home() / ".local/state/tenant-issue-os/nyc311-filing.json")


def snapshot(session):
    cap = max(1, int(os.environ.get("AUTO_FILE_MAX_PORTAL_ATTEMPTS", "3")))
    overdue = (datetime.now(timezone.utc) - timedelta(minutes=30)).isoformat()
    state = FilingJob.state
    def count(predicate):
        return func.count().filter(predicate)
    counts = dict(session.execute(select(
        count(state == "pending").label("pending"),
        count(state == "failed").label("failed"),
        count(and_(state == "failed", FilingJob.attempts >= cap)).label("exhausted"),
        count(state == "blocked_portal").label("blocked_adapter"),
        count(state.in_(("submitting", "submission_unknown"))).label("awaiting_reconciliation"),
        count(state == "awaiting_human_verification").label("needs_human"),
        count(and_(state.in_(("pending", "claimed")), FilingJob.created_at < overdue)).label("overdue"),
    ).where(FilingJob.filing_channel.in_(("portal_playwright", "portal_playwright_pilot")))).mappings().one())
    counts["last_receipt_at"] = session.scalar(select(func.max(ServiceRequestCase.submitted_at)).join(
        FilingJob, FilingJob.job_id == ServiceRequestCase.filing_job_id
    ).where(FilingJob.filing_channel.in_(("portal_playwright", "portal_playwright_pilot")), FilingJob.state == "submitted"))
    # Only bounded category counts and a timestamp reach the public endpoint.
    return write_automation_status(_path(), **counts)


def public_status():
    data = read_automation_status(_path()) or {}
    adapter = form_contract.current()
    try:
        age = (datetime.now(timezone.utc) - datetime.fromisoformat(data["updated_at"])).total_seconds()
    except (KeyError, TypeError, ValueError):
        age = -1
    state = "observed"
    if not 0 <= age < max(1800, 2 * int(os.environ.get("AUTOMATION_FILING_IDLE_SECONDS", "900"))):
        state = "unverified"
    elif data.get("failed") or data.get("blocked_adapter") or data.get("overdue") or data.get("needs_human"):
        state = "filing_needs_attention"
    elif adapter["state"] != "entry_verified":
        state = "adapter_" + str(adapter["state"])
    elif data.get("awaiting_reconciliation"):
        state = "reconciliation_required"
    return {"state": state, "has_error": state != "observed", "adapter": adapter,
            **{k: data.get(k) for k in ("pending", "failed", "exhausted", "blocked_adapter", "overdue",
               "needs_human", "awaiting_reconciliation", "last_receipt_at", "updated_at")}}
