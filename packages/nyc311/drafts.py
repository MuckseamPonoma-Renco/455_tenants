from __future__ import annotations
import os
import re
from zoneinfo import ZoneInfo
from sqlalchemy import select
from sqlalchemy.orm import object_session
from packages.db import Incident, RawMessage, get_session
from packages.local_env import load_local_env_file
from packages.nyc311.address import canonicalize_building_address
from packages.nyc311.models import FilingDraft
from packages.timeutil import normalize_timestamp

NY = ZoneInfo("America/New_York")


def _env(name: str, default: str = "") -> str:
    value = os.environ.get(name)
    return value if value is not None and value != "" else default


def _asset_label(asset: str | None) -> str:
    return {
        "elevator_north": "north elevator",
        "elevator_south": "south elevator",
        "elevator_both": "both elevators",
        None: "building elevator service",
        "": "building elevator service",
    }.get(asset, asset or "building condition")


def _public_subject(asset: str | None) -> str:
    return {
        "elevator_north": "North elevator",
        "elevator_south": "South elevator",
        "elevator_both": "Both elevators",
        None: "Elevator",
        "": "Elevator",
    }.get(asset, "Elevator")


def _short_description(inc: Incident) -> str:
    subject = _public_subject(inc.asset)
    summary = " ".join((inc.summary or "").split()).lower()
    raw_texts: list[str] = []
    refs = [ref.strip() for ref in (inc.proof_refs or "").split(",") if ref.strip()]
    if refs:
        attached_session = object_session(inc)
        if attached_session is not None:
            rows = attached_session.scalars(select(RawMessage).where(RawMessage.message_id.in_(refs))).all()
        else:
            with get_session() as session:
                rows = session.scalars(select(RawMessage).where(RawMessage.message_id.in_(refs))).all()
        rows = sorted(rows, key=lambda row: int(row.ts_epoch or 0), reverse=True)
        raw_texts = [" ".join((row.text or "").split()).lower() for row in rows if row.text]

    # A materialized/model summary may be stale or contain an unsupported
    # symptom. Prefer the retained source messages whenever available.
    text = " ".join(raw_texts).strip() if raw_texts else summary

    if re.search(r"\b(?:cannot|can['’]?t)\s+be\s+called\s+from\s+(?:the\s+)?basement\b|\bbasement\s+call\s+button\b.{0,30}\b(?:fail|fails|not\s+working)\b", text):
        return f"{subject} does not respond to the basement call button."
    if re.search(r"\b(?:not|doesn['’]?t|didn['’]?t|won['’]?t|wouldn['’]?t)\s+(?:go|going|stop)\b.{0,35}\b(?:basement|b)\b", text):
        return f"{subject} fails to serve the basement."
    if "stopping on each floor" in text or "stopping on every floor" in text:
        return f"{subject} stopping on every floor."
    if "trapped a passenger" in text and "stuck" in text:
        return f"{subject} stuck and trapped a passenger."
    if "trapped a passenger" in text:
        return f"{subject} trapped a passenger."
    if "problematic ride" in text or "rough ride" in text or "behaving badly" in text:
        return f"{subject} operating roughly."
    if re.search(r"\bskip(?:s|ped|ping)?\s+(?:(?:our|my|the|a)\s+)?floors?\b", text):
        return f"{subject} skipping floors."
    if "clunk" in text and ("bounce" in text or "bounced" in text) and ("slow" in text or "slo-mo" in text):
        return f"{subject} made a loud clunk, bounced, and opened slowly."
    if "clunk" in text or "bounce" in text or "bounced" in text or "slo-mo" in text:
        return f"{subject} operating roughly."
    if "stop" in text and "each floor" in text:
        return f"{subject} stopping on each floor."
    if "one working elevator" in text or "down to one working elevator" in text:
        return "Only one elevator working."
    if "stuck" in text:
        if inc.asset == "elevator_both":
            # A combined outage may say one car is stuck while the other is
            # simply unavailable. Do not assign that symptom to both cars.
            return "Both elevators down."
        return f"{subject} stuck."
    if "reduced or not working" in text or "not working" in text or "down" in text or "dead" in text:
        if inc.asset == "elevator_both":
            return "Both elevators down."
        return f"{subject} dead."
    return f"{subject} not working."


# A mention prompts review; it is never itself evidence that weather caused the outage.
_WEATHER_CONTEXT = re.compile(
    r"\b(?:weather|(?:thunder|snow|wind|rain|ice|tropical)?storms?|downpours?|"
    r"rain(?:s|ed|ing|fall)?|flood(?:s|ed|ing)?|hurricanes?|blizzards?|tornado(?:es)?|"
    r"snow(?:ed|ing|fall)?|high winds?|heavy winds?|lightning|tempest(?:s|ad)?|"
    r"tormentas?|lluvias?|hurac[aá]n(?:es)?|inundaci[oó]n(?:es)?|mal tiempo|"
    r"шторм\w*|гроз\w*|погод\w*|дожд\w*|ураган\w*|буря|снегопад\w*)\b",
    re.IGNORECASE,
)


def source_supports_unknown_weather(payload: dict) -> bool:
    """Use the City's explicit unknown option only on bound sources without weather evidence."""
    from packages.db import SessionLocal
    from packages.incident.source_observation import source_hash
    from packages.whatsapp.attachments import parse_attachment_manifest

    evidence = payload.get("source_evidence") or {}
    message_id = evidence.get("message_id")
    refs = set(filter(None, (payload.get("incident", {}).get("proof_refs") or "").split(",")))
    if not message_id or message_id not in refs or _WEATHER_CONTEXT.search(payload.get("description") or ""):
        return False
    with SessionLocal() as session:
        sources = {raw.message_id: raw for raw in session.scalars(select(RawMessage).where(RawMessage.message_id.in_(refs)))}
        if sources.keys() != refs or source_hash(sources[message_id].text) != evidence.get("source_sha256"):
            return False
        for raw in sources.values():
            context = parse_attachment_manifest(raw.attachments).get("message_context") or {}
            if _WEATHER_CONTEXT.search(raw.text) or _WEATHER_CONTEXT.search(str(context.get("reply_text") or "")):
                return False
    return True


def build_filing_draft(inc: Incident, *, preferred_message_id: str | None = None) -> FilingDraft | None:
    load_local_env_file()
    building_name = _env("BUILDING_NAME", "Building")
    address = canonicalize_building_address()
    notes = _env("BUILDING_NOTES", "")

    if inc.category != "elevator":
        return None

    from packages.incident import source_observation as observations
    evidence = None
    if observations.required():
        attached = object_session(inc)
        if attached is not None:
            evidence = observations.filing_evidence(attached, inc, preferred_message_id=preferred_message_id)
        else:
            with get_session() as session:
                stored=session.get(Incident,inc.incident_id)
                evidence=observations.filing_evidence(session,stored,preferred_message_id=preferred_message_id) if stored is not None else None
        if evidence is None:
            return None
    subject = _asset_label(evidence[2]['asset'] if evidence else inc.asset)
    description = evidence[2]['public_summary'] if evidence else _short_description(inc)
    issue_title = "defective operation" if any(
        token in description.casefold()
        for token in ("clunk", "bounced", "opened slowly", "operating roughly", "basement")
    ) else "outage"

    if evidence:
        issue_title = 'defective operation' if evidence[2]['state']=='malfunction' else 'reduced service' if evidence[2]['state']=='partial_service' else 'outage'
    payload = {
        "incident_id": inc.incident_id,
        "complaint_type": "Elevator or Escalator Complaint",
        "problem": "Not Working or Defective",
        "title": f"{subject.title()} {issue_title} at {building_name}",
        "description": description.strip(),
        "building": {
            "name": building_name,
            **address,
        },
        "submission": {"mode": "anonymous"},
        "incident": {
            "category": inc.category,
            "asset": inc.asset,
            "severity": int(inc.severity or 0),
            "start_ts": normalize_timestamp(inc.start_ts, fallback=inc.start_ts_epoch),
            "end_ts": normalize_timestamp(inc.end_ts, fallback=inc.end_ts_epoch),
            "proof_refs": inc.proof_refs,
            "witness_count": int(inc.witness_count or 0),
            "report_count": int(inc.report_count or 0),
        },
        "portal_filing_notes": [
            "Open the NYC311 portal elevator complaint flow.",
            "Use Additional Details = Bldg w/ Multiple Devices.",
            "Paste the generated description exactly.",
            "Resolve the building address and submit anonymously.",
            "Capture the service request number and post it back to /mobile/filings/{job_id}/submitted.",
        ],
    }

    if evidence:
        raw, decision, observation = evidence
        payload['source_evidence'] = {'message_id':raw.message_id,'source_sha256':observation['source_sha256'],
            'state':observation['state'],'time_scope':observation['time_scope'],'certainty':observation['certainty'],
            'condition_kind':observations.condition_kind(observation)}
        payload['incident']['asset'] = observation['asset']
        payload['incident']['start_ts'] = normalize_timestamp(raw.ts_iso, fallback=raw.ts_epoch)
        payload['incident']['end_ts'] = None
        payload['incident']['proof_refs'] = ','.join(dict.fromkeys([raw.message_id, *observation.get('context_message_ids', [])]))
        payload['incident']['report_count'] = 1
        payload['incident']['witness_count'] = 1
    return FilingDraft(
        complaint_type="Elevator or Escalator Complaint",
        form_target="elevator_not_working",
        title=f"Auto-file elevator complaint for {subject}",
        description=description.strip(),
        category=inc.category,
        incident_id=inc.incident_id,
        payload=payload,
    )
