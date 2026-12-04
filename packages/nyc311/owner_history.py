"""One explicit owner filing covering selected, dated observations from the same day."""

from datetime import datetime, timezone
import hashlib
import json
from zoneinfo import ZoneInfo

from sqlalchemy import select

from packages.db import (
    FilingJob,
    Incident,
    MessageDecision,
    RawMessage,
    ServiceRequestCase,
)
from packages.incident import source_observation as facts
from packages.nyc311.planner import OWNER_REVIEW_READY, _payload_sha256, try_filing_lock
from packages.timeutil import normalize_timestamp, parse_ts_to_epoch

KIND = "owner_elevator_history"
CHANNEL = "owner_assisted_history"
READY = "owner_history_ready"
NY = ZoneInfo("America/New_York")


def is_history(job):
    return (
        getattr(job, "job_type", None) == KIND
        and getattr(job, "filing_channel", None) == CHANNEL
    )


def deadline(job):
    # The owner's action window is separate from the date of the incident on the city form.
    created = parse_ts_to_epoch(job.created_at)
    if created is None:
        return None
    try:
        renewal = (
            json.loads(getattr(job, "payload_json", None) or "{}")
            .get("owner_history", {})
            .get("renewed_at")
        )
    except (TypeError, ValueError, AttributeError):
        return None
    if renewal is not None:
        renewed = parse_ts_to_epoch(renewal)
        return renewed + 86400 if renewed is not None and renewed >= created else None
    return created + 86400


def waiting_for_alert(session, now):
    oldest = datetime.fromtimestamp(now - 86400, timezone.utc).isoformat()
    return (
        session.scalar(
            select(FilingJob.job_id)
            .where(
                FilingJob.job_type == KIND,
                FilingJob.state == READY,
                (FilingJob.created_at > oldest) | (FilingJob.updated_at > oldest),
            )
            .limit(1)
        )
        is not None
    )


def _observations(session, day, ids):
    if len(ids) < 2 or len(set(ids)) != len(ids):
        raise ValueError("Choose distinct reports for the requested day.")
    result = []
    for mid in ids:
        raw = session.get(RawMessage, mid)
        decision = session.get(MessageDecision, mid)
        observation = facts.from_decision(decision, raw) if raw and decision else None
        if (
            not observation
            or not facts.source_can_file(raw)
            or not observation["include"]
            or observation["category"] != "elevator"
            or observation["publication"] != "allowed"
            or observation["state"]
            not in {"outage", "partial_service", "malfunction", "condition"}
            or json.loads(decision.final_json or "{}").get("alias_of")
            or raw.ts_epoch is None
            or datetime.fromtimestamp(raw.ts_epoch, NY).date().isoformat() != day
        ):
            raise ValueError(
                "A selected report is not a verified elevator observation for that day."
            )
        result.append(
            {
                "message_id": mid,
                "source_sha256": facts.source_hash(raw.text or ""),
                "epoch": raw.ts_epoch,
                "incident_id": decision.incident_id,
                "asset": observation["asset"],
                "state": observation["state"],
                "time_scope": observation["time_scope"],
                "certainty": observation["certainty"],
                "condition_kind": facts.condition_kind(observation),
            }
        )
    result.sort(key=lambda r: (r["epoch"], r["message_id"]))
    if not result[-1]["incident_id"] or result[-1]["epoch"] == result[-2]["epoch"]:
        raise ValueError(
            "A unique latest source with an incident is required to place the issued case number."
        )
    return result


def _original_jobs(session, job_ids, rows, owner_id=None):
    if not job_ids or len(set(job_ids)) != len(job_ids):
        raise ValueError("Choose the original distinct pre-submission jobs.")
    mids = {r["message_id"] for r in rows}
    incidents = {r["incident_id"] for r in rows if r["incident_id"]}
    if session.scalar(
        select(ServiceRequestCase.id).where(
            ServiceRequestCase.incident_id.in_(incidents)
            | ServiceRequestCase.filing_job_id.in_(job_ids)
        )
    ):
        raise ValueError("A selected incident already has a city receipt.")
    competing = select(FilingJob.job_id).where(
        FilingJob.incident_id.in_(incidents),
        FilingJob.state.in_(
            (
                "pending",
                "failed",
                "blocked_portal",
                "awaiting_human_verification",
                OWNER_REVIEW_READY,
                "claimed",
                "submitting",
                "submission_unknown",
                "submitted",
                READY,
            )
        ),
    )
    groups = select(FilingJob).where(FilingJob.job_type == KIND)
    if owner_id is not None:
        competing = competing.where(FilingJob.job_id != owner_id)
        groups = groups.where(FilingJob.job_id != owner_id)
    if session.scalar(competing):
        raise ValueError("Another filing already owns a selected incident.")
    for group in session.scalars(groups):
        other = json.loads(group.payload_json)["owner_history"]["sources"]
        if mids.intersection(r["message_id"] for r in other):
            raise ValueError("A historical filing already covers one of these reports.")
    records = []
    for jid in sorted(job_ids):
        j = session.get(FilingJob, jid)
        if (
            not j
            or j.state != "skipped"
            or j.filing_channel not in ("portal_playwright", "portal_playwright_pilot")
            or "no final submission click occurred" not in (j.notes or "")
            or "final submit armed" in (j.notes or "")
        ):
            raise ValueError(
                "A selected original job lacks verified pre-submission evidence."
            )
        payload = json.loads(j.payload_json)
        ev = payload.get("source_evidence") or {}
        if not any(
            r["message_id"] == ev.get("message_id")
            and r["source_sha256"] == ev.get("source_sha256")
            and r["incident_id"] == j.incident_id
            for r in rows
        ):
            raise ValueError(
                "The original job is not bound to one of the selected reports."
            )
        records.append((j, payload))
    if any(
        p["building"] != records[0][1]["building"]
        or j.complaint_type != records[0][0].complaint_type
        for j, p in records
    ):
        raise ValueError("The reports require different buildings or city forms.")
    return records


def _job_refs(records):
    return [
        {"job_id": j.job_id, "payload_sha256": _payload_sha256(j)} for j, _ in records
    ]


def validate(session, job, now):
    if not is_history(job) or now >= (deadline(job) or 0):
        raise ValueError("The owner's historical filing window has expired.")
    return _validate_sources(session, job)


def _validate_sources(session, job):
    payload = json.loads(job.payload_json)
    group = payload["owner_history"]
    rows = _observations(
        session, group["day"], [r["message_id"] for r in group["sources"]]
    )
    originals = _original_jobs(
        session, [j["job_id"] for j in group["original_jobs"]], rows, job.job_id
    )
    last = rows[-1]
    if (
        rows != group["sources"]
        or _job_refs(originals) != group["original_jobs"]
        or job.incident_id != last["incident_id"]
        or payload["source_evidence"]["message_id"] != last["message_id"]
        or parse_ts_to_epoch(payload["incident"]["start_ts"]) != last["epoch"]
    ):
        raise ValueError(
            "The historical filing must be reviewed against its sources again."
        )
    return payload


def prepare(
    session,
    day,
    message_ids,
    job_ids,
    description,
    now,
    *,
    preview=False,
    renew_expired=False,
):
    """The operator names every source. Normal capture never calls this entry point."""
    if not preview and not try_filing_lock(session):
        raise ValueError("The filing queue is busy.")
    if not description.strip() or len(description) > 2000:
        raise ValueError("A city-ready description is required.")
    key = (
        "owner-history:"
        + hashlib.sha256(json.dumps(sorted(message_ids)).encode()).hexdigest()
    )
    query = select(FilingJob).where(FilingJob.dedupe_key == key)
    prior = session.scalar(query if preview else query.with_for_update())
    if prior:
        saved = json.loads(prior.payload_json)
        if (
            not is_history(prior)
            or saved["description"] != description
            or saved["owner_history"]["day"] != day
            or sorted(job_ids)
            != [j["job_id"] for j in saved["owner_history"]["original_jobs"]]
        ):
            raise ValueError(
                "This group already has a different filing. Reconcile it first."
            )
        if renew_expired:
            end = deadline(prior)
            if end is None:
                raise ValueError("The original handoff window cannot be verified.")
            if now >= end:
                if (
                    prior.state != READY
                    or prior.claimed_at
                    or prior.completed_at
                    or prior.attempts != 0
                    or any(
                        marker in (prior.notes or "")
                        for marker in (
                            "owner filing started=",
                            "final submit armed",
                            "Safari tab=",
                            "city receipt=",
                        )
                    )
                ):
                    raise ValueError(
                        "A possible submission must be reconciled before any renewal."
                    )
                _validate_sources(session, prior)
                if not preview:
                    stamp = datetime.fromtimestamp(now, timezone.utc).isoformat()
                    old_digest = _payload_sha256(prior)
                    saved["owner_history"]["renewed_at"] = stamp
                    prior.payload_json = json.dumps(
                        saved, ensure_ascii=False, sort_keys=True
                    )
                    prior.updated_at = stamp
                    prior.notes = (
                        (prior.notes or "")
                        + f" | Owner explicitly renewed untouched handoff at {stamp}, previous expiry {end}, prior payload {old_digest}"
                    )
        return prior
    if renew_expired:
        raise ValueError("An existing matching owner handoff is required for renewal.")
    rows = _observations(session, day, message_ids)
    originals = _original_jobs(session, job_ids, rows)
    last = rows[-1]
    template, base = originals[0]
    incident = session.get(Incident, last["incident_id"])
    if not incident or incident.category != "elevator":
        raise ValueError("The latest supporting incident is unavailable.")
    evidence = {
        k: last[k]
        for k in (
            "message_id",
            "source_sha256",
            "state",
            "time_scope",
            "certainty",
            "condition_kind",
        )
    }
    witnesses = {session.get(RawMessage, r["message_id"]).sender_hash for r in rows}
    incident_data = dict(
        base["incident"],
        incident_id=incident.incident_id,
        asset=last["asset"],
        status=incident.status,
        start_ts=normalize_timestamp(None, fallback=last["epoch"]),
        end_ts=None,
        proof_refs=",".join(r["message_id"] for r in rows),
        report_count=len(rows),
        witness_count=len(witnesses),
    )
    payload = dict(
        base,
        incident=incident_data,
        incident_id=incident.incident_id,
        title="Reported elevator stoppages",
        source_evidence=evidence,
        description=description,
        owner_history={
            "day": day,
            "sources": rows,
            "original_jobs": _job_refs(originals),
        },
    )
    stamp = datetime.fromtimestamp(now, timezone.utc).isoformat()
    job = FilingJob(
        dedupe_key=key,
        incident_id=incident.incident_id,
        job_type=KIND,
        filing_channel=CHANNEL,
        state=READY,
        complaint_type=template.complaint_type,
        form_target=template.form_target,
        attempts=0,
        payload_json=json.dumps(payload, ensure_ascii=False, sort_keys=True),
        created_at=stamp,
        updated_at=stamp,
        notes="Owner requested one separate historical report using the original observation dates.",
    )
    if not preview:
        session.add(job)
        session.flush()
    return job
