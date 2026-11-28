"""Private, read-only evidence that an uncertain attempt has been investigated."""
from datetime import datetime, timedelta
import hashlib
import json
import os
from pathlib import Path
import re

from sqlalchemy import select

from packages.db import RawMessage, ServiceRequestCase
from packages.timeutil import parse_ts_to_epoch
from packages.nyc311.filing_identity import filing_identity


def review_directory():
    return Path(os.environ.get("NYC311_RECONCILIATION_DIR") or
                Path.home() / ".local/state/tenant-issue-os/nyc311-reconciliation")


def attempt_digest(session, job):
    """Bind the submitted payload, attempt fence, and the retained evidence cited in that payload."""
    if job.state != "submission_unknown" or not job.attempts or not job.claimed_at:
        return None
    identity = filing_identity(job.complaint_type, job.form_target, job.payload_json)
    if identity is None:
        return None
    ids = identity.proofs | ({identity.primary} if identity.primary else set())
    if not ids:
        return None
    sources = session.execute(select(
        RawMessage.message_id, RawMessage.chat_name, RawMessage.sender_hash, RawMessage.source,
        RawMessage.ts_iso, RawMessage.ts_epoch, RawMessage.text, RawMessage.attachments,
    ).where(RawMessage.message_id.in_(ids)).order_by(RawMessage.message_id)).all()
    if len(sources) != len(ids):
        return None
    image = {"job": {c.name: getattr(job, c.name) for c in job.__table__.columns},
             "sources": [list(row) for row in sources]}
    encoded = json.dumps(image, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(encoded).hexdigest()


def _evidence_bytes(directory, digest):
    if not re.fullmatch("[0-9a-f]{64}", digest):
        raise ValueError("Invalid review evidence digest")
    blob = (directory / "evidence" / f"{digest}.json").read_bytes()
    if hashlib.sha256(blob).hexdigest() != digest:
        raise ValueError("Review evidence changed")
    return blob


def is_reviewed(session, job, *, now):
    directory = review_directory()
    try:
        receipt = json.loads((directory / f"{job.job_id}.json").read_bytes())
        if receipt["version"] != 1:
            return False
        evidence = json.loads(_evidence_bytes(directory, receipt["evidence_sha256"]))
        reviewed = datetime.fromisoformat(evidence["reviewed_at"].replace("Z", "+00:00"))
        updated = datetime.fromisoformat(job.updated_at.replace("Z", "+00:00"))
        if not (updated <= reviewed <= now and evidence["outcome"] == "unconfirmed_no_retry"
                and evidence["job_id"] == job.job_id and evidence["reviewer"].strip()
                and isinstance(evidence["checks"], list) and evidence["checks"]
                and all(check["source"].strip() and check["finding"].strip() for check in evidence["checks"])):
            return False
        for check in evidence["checks"]:
            _evidence_bytes(directory, check["artifact_sha256"])
        recorded = evidence["attempt_sha256"]
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return False
    if not isinstance(recorded, str) or recorded != attempt_digest(session, job):
        return False
    return session.scalar(select(ServiceRequestCase.filing_job_id).where(
        ServiceRequestCase.filing_job_id == job.job_id).limit(1)) is None


def counts(session, jobs, now):
    try:
        stale_minutes = max(1, int(os.environ.get("CLAIM_STALE_MINUTES", "30")))
    except ValueError:
        stale_minutes = 30
    cutoff = (now - timedelta(minutes=stale_minutes)).timestamp()
    in_progress = unresolved = reviewed = 0
    for job in jobs:
        if job.state == "submitting":
            stamp = parse_ts_to_epoch(job.updated_at or job.claimed_at) or 0
            if cutoff < stamp <= now.timestamp():
                in_progress += 1
            else:
                unresolved += 1
        elif job.state == "submission_unknown":
            if is_reviewed(session, job, now=now):
                reviewed += 1
            else:
                unresolved += 1
    return {"awaiting_reconciliation": unresolved + reviewed, "reviewed_unconfirmed": reviewed,
            "unreviewed_reconciliation": unresolved, "submitting_in_progress": in_progress}
