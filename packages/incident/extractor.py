from __future__ import annotations

import datetime
import json
import os
import re
from sqlalchemy import func
from zoneinfo import ZoneInfo
from packages.audit import compute_message_id
from packages.db import FilingJob, Incident, IncidentWitness, MessageDecision, RawMessage, ServiceRequestCase, WatchdogAction
from packages.incident.rules import (
    CURRENT_STATE_REFERENCE,
    ELAPSED_ELEVATOR_EVENT,
    HISTORICAL_ELEVATOR_REFERENCE,
    classify_rules,
    explicit_elevator_asset,
    explicit_laundry_asset,
    ELEVATOR_FUNCTIONAL_DEFECT,
    PARTIAL_SERVICE,
    CONTEXTUAL_CONFIRMED_OUTAGE,
    elevator_restoration_text,
    BACK,
    FLOOR_SERVICE_NORMAL,
    text_explicitly_supports_category,
)
from packages.incident import source_observation as observations
from packages.llm.classifier import llm_classify_message, llm_review_decision
from packages.llm.triage import should_call_llm
from packages.nyc311.planner import ensure_filing_job_for_incident, incident_is_auto_eligible
from packages.nyc311.tracker import attach_manual_cases_from_text
from packages.whatsapp.parser import is_media_placeholder_text
from packages.incident.building_conditions import building_condition_presentation

OTHER_WINDOW_SECONDS = int(os.environ.get("OTHER_WINDOW_SECONDS", "21600"))
ELEVATOR_SILENCE_GAP_SECONDS = int(os.environ.get("ELEVATOR_SILENCE_GAP_SECONDS", "7200"))
ELEVATOR_CONTINUATION_MAX_SECONDS = int(os.environ.get("ELEVATOR_CONTINUATION_MAX_SECONDS", "604800"))
RECENT_CHAT_CONTEXT_DAYS = int(os.environ.get("RECENT_CHAT_CONTEXT_DAYS", "3"))
RECENT_CHAT_CONTEXT_WINDOW_SECONDS = int(
    os.environ.get("RECENT_CHAT_CONTEXT_WINDOW_SECONDS", str(RECENT_CHAT_CONTEXT_DAYS * 86400))
)
RECENT_CHAT_CONTEXT_LIMIT = int(os.environ.get("RECENT_CHAT_CONTEXT_LIMIT", "80"))
RECENT_RELATED_CONTEXT_DAYS = int(os.environ.get("RECENT_RELATED_CONTEXT_DAYS", "14"))
RECENT_RELATED_CONTEXT_LIMIT = int(os.environ.get("RECENT_RELATED_CONTEXT_LIMIT", "40"))
RECENT_INCIDENT_CONTEXT_DAYS = int(os.environ.get("RECENT_INCIDENT_CONTEXT_DAYS", "7"))
RECENT_INCIDENT_CONTEXT_LIMIT = int(os.environ.get("RECENT_INCIDENT_CONTEXT_LIMIT", "16"))
LLM_MODE = os.environ.get("LLM_MODE", "uncertain").lower().strip()
BUILDING_TZ = ZoneInfo(os.environ.get("BUILDING_TIMEZONE", "America/New_York"))
VALID_CATEGORIES = {
    "elevator",
    "heat_hot_water",
    "leaks_water_damage",
    "pests",
    "security_access",
    "fire_safety",
    "laundry",
    "other",
}
NONISSUE_GUARDRAIL_CONFIDENCE = int(os.environ.get("NONISSUE_GUARDRAIL_CONFIDENCE", "85"))
AUTHORITATIVE_RULE_EVENT_TYPES = {"outage", "still_out", "restore"}
SOURCE_PHONE_RE = re.compile(r"(?<!\d)(?:\+?1[\s.\-]?)?(?:\(\d{3}\)|\d{3})[\s.\-]\d{3}[\s.\-]\d{4}(?!\d)")
SOURCE_EMAIL_RE = re.compile(r"\b[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,}\b", re.IGNORECASE)
SOURCE_UNIT_LINE_RE = re.compile(r"^(?:apt\.?|apartment|unit)?\s*\d{1,3}[A-Z]?(?:\s+here)?\.?$", re.IGNORECASE)
SOURCE_TIME_LINE_RE = re.compile(r"^\d{1,2}:\d{2}\s*(?:AM|PM)?$", re.IGNORECASE)
SOURCE_CONTACT_LINE_RE = re.compile(r"^~?\s*[A-Z][A-Za-z.'-]*(?:\s+[A-Z][A-Za-z.'-]*){0,3}$")
SOURCE_PERSON_ACTION_RE = re.compile(
    r"(?:\s+(?:and|,)?\s*)?\b(?:has\s+)?"
    r"(?:reported|informed|notified|told|texted|called|contacted|messaged|sent)\s+"
    r"(?:it\s+)?(?:to\s+)?(?!(?:from|by|at|on|in|for|the|a|an|it|us|them|me|this|that)\b)[A-Z][A-Za-z.'-]+(?:\s+[A-Z][A-Za-z.'-]+){0,2}\b\.?",
    re.IGNORECASE,
)
SOURCE_LEADING_PERSON_RE = re.compile(
    r"^[A-Z][A-Za-z.'-]*(?:\s+[A-Z][A-Za-z.'-]*){0,2}\s+"
    r"(?:said|says|reported|asked|texted|called|wrote)\b[:,]?\s*",
    re.IGNORECASE,
)
SOURCE_AS_PER_PERSON_RE = re.compile(
    r"(?:\s*[,;:]?\s*)\b(?:as per|according to)\s+"
    r"[A-Z][A-Za-z.'-]*(?:\s+[A-Z][A-Za-z.'-]*){0,2}\b",
    re.IGNORECASE,
)
SOURCE_REPORT_PREFIX_RE = re.compile(
    r"^(?:a\s+)?(?:tenant|resident|user|message)\s+(?:[A-Z][A-Za-z.'-]*(?:\s+[A-Z][A-Za-z.'-]*)?\s+)?"
    r"(?:reports?|indicates?)\s+(?:that\s+)?",
    re.IGNORECASE,
)
SOURCE_ISSUE_KEYWORD_RE = re.compile(
    r"\b(elevator|elevators|lift|lifts|handrail|stair|stairs|heat|hot water|leak|mold|roach|mice|rat|"
    r"door|lock|intercom|security|water|boiler|broken|kaputt|stuck|down|out|working|no longer|"
    r"detaching|unsafe|fixed|restored|service|repaired|repair)\b",
    re.IGNORECASE,
)
SOURCE_COMMON_OTHER_ISSUE_RE = re.compile(
    r"\b(stair|stairs|stairwell|hall|hallway|lobby|laundry|basement|roof|common|building|"
    r"handrail|spill|smoke|garbage|trash|odor|hazard|unsafe|detaching|broken|blocked|closed|"
    r"dirty|flood|leak|water|vent|louvers?|paper towel|drain|sprinkler)\b",
    re.IGNORECASE,
)
SOURCE_FIRST_PERSON_HEDGE_RE = re.compile(
    r"^(?:i\s+(?:think|guess|believe)|maybe|possibly|seems?\s+like|looks?\s+like|apparently)\b[:,]?\s*",
    re.IGNORECASE,
)
SOURCE_ELEVATOR_ONLY_FRAGMENT_RE = re.compile(
    r"\b(?:(?P<asset_before>north|south)\s+(?:lift|elevator)s?\s+(?:is\s+)?"
    r"(?:the\s+)?only(?:\s+(?:one|lift|elevator))?"
    r"|only\s+(?:the\s+)?(?P<asset_after>north|south)\s+(?:lift|elevator)s?)\b",
    re.IGNORECASE,
)
SOURCE_ELEVATOR_WORKING_RE = re.compile(
    r"\b(working|operational|running|in\s+service|restored|back\s+(?:up|on|in\s+service))\b",
    re.IGNORECASE,
)
SOURCE_ELEVATOR_AFFECTED_RE = re.compile(
    r"\b(out|down|broken|stuck|not\s+working|out\s+of\s+service|shutdown|shut\s*off)\b",
    re.IGNORECASE,
)
SENSITIVE_INTERPERSONAL_SECURITY_RE = re.compile(
    r"\b(?:walk(?:ed|ing)?\s+(?:up\s+)?(?:from\s+)?behind|"
    r"squeez(?:ed|ing)\s+(?:himself|herself|themselves|next\s+to)|"
    r"follow(?:ed|ing)|stalk(?:ed|ing)|grop(?:ed|ing)|grab(?:bed|bing)|"
    r"harass(?:ed|ment)|assault(?:ed)?|unwanted\s+(?:touch|contact)|warn\s+women|"
    r"(?:hang(?:ing)?\s+out|linger(?:ing)?)\b[^.!?\n]{0,100}\b(?:in\s*front\s+of|outside)\s+(?:the\s+)?building|"
    r"(?:enter(?:ed|ing)?|access(?:ed|ing)?)\b[^.!?\n]{0,100}\b(?:apartment|unit)\b[^.!?\n]{0,100}\bwithout\s+consent|"
    r"\bwithout\s+consent\b[^.!?\n]{0,100}\b(?:enter(?:ed|ing)?|access(?:ed|ing)?)\b)\b",
    re.IGNORECASE,
)
CONTEXTUAL_ELEVATOR_RESTORE_RE = re.compile(
    r"\b(?:he|she|they|child|kid|person|passenger|guy)\b[^.!?\n]{0,80}\bout\s+now\b"
    r"|\b(?:all|both)\s+(?:elevators?|lifts?)?\s*(?:(?:are|were|might\s+be|may\s+be)\s+)?(?:currently\s+)?[\"'“”]?(?:working|functioning|operational|running)[\"'“”]?\b"
    r"|\bboth\s+work\s+now\b"
    r"|\b(?:north\s*(?:&|and)\s*south|south\s*(?:&|and)\s*north)\s+(?:elevators?|lifts?)?\s*(?:are\s+)?(?:working|functioning|operational|running)\b"
    r"|\b(?:north|south)(?:\s+(?:elevator|lift|one))?\s+(?:is\s+)?back\s+in\s+service\b"
    r"|\b(?:north|south)(?:\s+(?:elevator|lift|one))?\s+(?:is\s+)?working\s+now\b"
    r"|\brode\s+(?:the\s+)?(?:north|south)(?:\s+(?:elevator|lift|one))?[^.!?\n]{0,40}\bseemed\s+fine\b"
    r"|\b(?:i\s+)?(?:just\s+)?heard\s+it\s+moving\b"
    r"|\bit(?:'s|\s+is)\s+moving\b",
    re.IGNORECASE,
)
CONTEXTUAL_ELEVATOR_OUTAGE_RE = re.compile(
    r"\b(?:it|they|north|south|one|other|both)\s+(?:(?:was|were|is|are|still|again|both|also|currently|now)\s+)*(?:out|down|dead|stuck|not\s+working)\b"
    r"|\b(?:no|zero)\s+(?:elevators?|lifts?)\b"
    r"|\b(?:mechanic|mechanics)\b[^.!?\n]{0,120}\b(?:called|not\s+arrived|not\s+here|arriv(?:ed|ing)|coming|in\s+the\s+building|on\s+site)\b"
    r"|\b(?:excessive\s+heat|mechanical\s+room|heat\s+in\s+the\s+shaft)\b"
    r"|\bair\s+(?:is\s+)?blowing\b[^.!?\n]{0,100}\b(?:elevator|lift)\b"
    r"|\bwas\s+out\s+(?:around|at)\s+(?:\d{1,2}(?::\d{2})?|\d{3,4})\s*(?:a\.?m\.?|p\.?m\.?)?\b"
    r"|\b(?:mechanic|mechanics)\s+(?:is|are)\s+here\b"
    r"|\bcalled\s+(?:the\s+)?(?:mechanic|mechanics)\b"
    r"|\bno\s+(?:mechanic|mechanics|technician)\b"
    r"|\bput(?:ting)?\s+in\s+a\s+call\b"
    r"|\b(?:mechanic|mechanics|technician)\b[^.!?\n]{0,120}\b(?:unable|can['’]?t|cannot|couldn['’]?t)\s+(?:to\s+)?(?:repair|fix)\b"
    r"|\b(?:they|it)\s+will\s+be\s+fixed\s+[\"'“”]?soon[\"'“”]?"
    r"|\b(?:one|1)\s+(?:is\s+)?working\b"
    r"|\bdown\s+to\s+(?:one|1)\b"
    r"|\bit(?:['’]s|\s+has)\s+been\s+\d+(?:\.\d+)?\s+hours?\b"
    r"|\bstill\s+(?:out|down)\b"
    r"|\bit\s+doesn['’]?t\s+stop\s+at\s+\d+\b",
    re.IGNORECASE,
)
CONTEXTUAL_ELEVATOR_MECHANISM_RE = re.compile(
    r"\b(?:properly\s+level(?:s|ed|ing)?(?:\s+itself)?|between\s+floors|"
    r"open(?:ing|s|ed)?\s+(?:the\s+)?doors?\s+when\s+it\s+is\s+between\s+floors)\b",
    re.IGNORECASE,
)
CONTEXTUAL_QUESTION_RE = re.compile(r"\?\s*(?:<This message was edited>)?\s*$", re.IGNORECASE)
CONTEXTUAL_RESTORE_CAUTION_RE = re.compile(
    r"\b(?:wouldn['’]?t\s+get\s+too\s+excited|heat\s+(?:is|was|remains)|"
    r"(?:excessive|too\s+much)\s+heat|overheating|might|may|seems?|seemed|skeptical|heard)\b"
    r"|[\"“”]\s*working\s*[\"“”]"
    r"|\bit(?:['’]s|\s+is)\s+moving\b",
    re.IGNORECASE,
)
CONTEXTUAL_NON_ELEVATOR_TOPIC_RE = re.compile(
    r"\b(?:wi-?fi|internet|laundry|washer|dryer|laundry\s+app|laundry\s+card|"
    r"washing\s+machine|fire\s*hose|firehouse|standpipe|sprinkler|"
    r"electrical|wiring|outlet|outlets|oven)\b",
    re.IGNORECASE,
)
CONTEXTUAL_HYPOTHETICAL_RE = re.compile(
    r"\b(?:fingers\s+crossed|hopefully|i\s+hope|we\s+hope)\b"
    r"|\b(?:doesn['’]?t|won['’]?t)\s+go\s+out\s+of\s+service\b",
    re.IGNORECASE,
)
CONTEXTUAL_CONFIRMATION_RE = re.compile(
    r"\b(?:same\s+(?:thing\s+)?happened\s+to\s+me|same\s+here)\b",
    re.IGNORECASE,
)
CONTEXTUAL_TOPIC_CONFIRMATION_RE = re.compile(
    r"\b(?:i\s+was\s+wondering\s+the\s+same\s+thing|same\s+here|me\s+too)\b",
    re.IGNORECASE,
)
CONTEXTUAL_REPLACEMENT_PROGRESS_RE = re.compile(
    r"\b(?:looks?\s+like\s+)?(?:replaced|replacement|in\s+(?:the\s+)?process\s+of\s+being\s+replaced)\b",
    re.IGNORECASE,
)
CONTEXTUAL_ELEVATOR_DIRECTION_RE = re.compile(
    r"^\s*same\s+going\s+(?:up|down)\W*$",
    re.IGNORECASE,
)
CONTEXTUAL_LIMITED_FIRE_EGRESS_RE = re.compile(
    r"\b(?:one|1)\s+(?:functional|working|usable|accessible)\s+fire[\s-]+stair(?:well)?s?\b",
    re.IGNORECASE,
)
REVIEWED_NONISSUE_CONTEXT_RE = re.compile(
    r"\bshould\s+never\s+enter\b[^.!?\n]{0,120}\b(?:24\s+hours?|notice)\b"
    r"|\bcame\s+with\s+(?:the\s+)?list\s+in\s+hand\b"
    r"|\bsticking\s+something\s+like\s+a\s+coat\s+hanger\b"
    r"|^\s*did\s+you\s+see\b[^?]*\?\s*$"
    r"|\bi\s+don['’]?t\s+hear\s+it\s+moving(?:\s+now)?\b"
    r"|\bfingers\s+crossed\b[^.!?\n]{0,120}\bgo\s+out\s+of\s+service\b",
    re.IGNORECASE,
)
CONTEXTUAL_LONG_LOOKBACK_RE = re.compile(
    r"\b(?:properly\s+level(?:s|ed|ing)?|between\s+floors|air\s+(?:is\s+)?blowing|"
    r"was\s+out\s+(?:around|at)\s+(?:\d{1,2}(?::\d{2})?|\d{3,4}))\b",
    re.IGNORECASE,
)
SOURCE_DEFAULT_REDACTED_NAMES = (
    "Emma",
    "Greg",
    "Hercules",
    "Jack",
    "Jacob",
    "Karen",
    "Meredith",
    "Molly",
    "Nic",
    "Piotr",
    "Tibor",
    "Val",
    "Wattle",
    "Weinreb",
    "Wojtek",
    "Yvonne",
)


def _now_iso():
    return datetime.datetime.now(datetime.UTC).isoformat().replace('+00:00', 'Z')


def _inc_id(cat: str, asset: str | None, ts_iso: str | None, title: str) -> str:
    return compute_message_id(cat, asset or "", ts_iso or "", title)[:32]


def _open_incidents_context(session, rm: RawMessage | None = None) -> list[dict]:
    cutoff = None
    if rm is not None and rm.ts_epoch is not None:
        cutoff = int(rm.ts_epoch) - RECENT_INCIDENT_CONTEXT_DAYS * 86400
    query = session.query(Incident)
    if cutoff is None:
        query = query.filter(Incident.status != "closed")
    else:
        query = query.filter(
            (Incident.status != "closed")
            | (Incident.last_ts_epoch.isnot(None) & (Incident.last_ts_epoch >= cutoff))
            | (Incident.end_ts_epoch.isnot(None) & (Incident.end_ts_epoch >= cutoff))
        )
    rows = query.order_by(Incident.last_ts_epoch.desc().nullslast()).limit(RECENT_INCIDENT_CONTEXT_LIMIT).all()
    return [
        {
            "incident_id": row.incident_id,
            "category": row.category,
            "asset": row.asset,
            "status": row.status,
            "severity": row.severity,
            "start_ts": row.start_ts,
            "end_ts": row.end_ts,
            "last_ts_epoch": row.last_ts_epoch,
            "summary": (row.summary or "")[:180],
        }
        for row in rows
    ]


def _message_context_row(msg: RawMessage, decision: MessageDecision | None = None, *, text_limit: int = 240) -> dict:
    row = {
        "message_id": msg.message_id,
        "source_sha256": observations.source_hash(msg.text or ""),
        "ts_epoch": msg.ts_epoch,
        "ts": msg.ts_iso,
        "sender": msg.sender,
        "source": msg.source,
        "text": (msg.text or "")[:text_limit],
    }
    if decision is not None:
        row.update(
            {
                "decision_is_issue": bool(decision.is_issue),
                "decision_category": decision.category,
                "decision_event_type": decision.event_type,
                "decision_source": decision.chosen_source,
                "incident_id": decision.incident_id,
            }
        )
    return row


def _recent_related_context(session, rm: RawMessage) -> list[dict]:
    txt = (rm.text or "").lower()
    key_tokens = [
        "elevator",
        "lift",
        "stuck",
        "out",
        "down",
        "dead",
        "work",
        "working",
        "mechanic",
        "heat",
        "hot water",
        "cold",
        "leak",
        "roach",
        "mice",
        "rat",
        "door",
        "lock",
        "intercom",
        "security",
        "fire hose",
        "firehose",
        "standpipe",
        "sprinkler",
        "laundry",
        "washer",
        "washing machine",
        "dryer",
        "mold",
        "boiler",
    ]
    hits = [token for token in key_tokens if token in txt]
    if not hits:
        return []

    query = (
        session.query(RawMessage, MessageDecision)
        .outerjoin(MessageDecision, RawMessage.message_id == MessageDecision.message_id)
        .filter(RawMessage.message_id != rm.message_id)
    )
    if rm.chat_name:
        query = query.filter(RawMessage.chat_name.in_(observations.chat_aliases(rm.chat_name)) if observations.required() else RawMessage.chat_name == rm.chat_name)
    if rm.ts_epoch is not None:
        query = query.filter(
            RawMessage.ts_epoch.isnot(None),
            RawMessage.ts_epoch <= rm.ts_epoch,
            RawMessage.ts_epoch >= int(rm.ts_epoch) - RECENT_RELATED_CONTEXT_DAYS * 86400,
        )
    rows = query.order_by(RawMessage.ts_epoch.desc().nullslast()).limit(160).all()

    out = []
    for msg, decision in rows:
        if is_media_placeholder_text(msg.text):
            continue
        lower = (msg.text or "").lower()
        decision_matches = bool(
            decision
            and decision.is_issue
            and any(token in (decision.category or "") for token in ("elevator", "heat", "leaks", "pests", "security"))
        )
        if any(token in lower for token in hits) or decision_matches:
            out.append(_message_context_row(msg, decision, text_limit=180))
        if len(out) >= RECENT_RELATED_CONTEXT_LIMIT:
            break
    out.reverse()
    return out


def _recent_chat_context(session, rm: RawMessage) -> list[dict]:
    query = (
        session.query(RawMessage, MessageDecision)
        .outerjoin(MessageDecision, RawMessage.message_id == MessageDecision.message_id)
        .filter(RawMessage.message_id != rm.message_id)
    )
    if rm.chat_name:
        query = query.filter(RawMessage.chat_name.in_(observations.chat_aliases(rm.chat_name)) if observations.required() else RawMessage.chat_name == rm.chat_name)
    if rm.ts_epoch is not None:
        query = query.filter(RawMessage.ts_epoch.isnot(None))
        query = query.filter(RawMessage.ts_epoch <= rm.ts_epoch)
        query = query.filter(RawMessage.ts_epoch >= int(rm.ts_epoch) - RECENT_CHAT_CONTEXT_WINDOW_SECONDS)
    rows = query.order_by(RawMessage.ts_epoch.desc().nullslast()).limit(RECENT_CHAT_CONTEXT_LIMIT).all()
    rows.reverse()
    result = [
        _message_context_row(row, decision)
        for row, decision in rows
        if not is_media_placeholder_text(row.text)
    ]
    if observations.required() and rm.attachments:
        from packages.whatsapp.media import attachment_context
        quoted=attachment_context(rm.attachments).get('message_context',{}).get('reply_text','')
        # Match retained messages, not an invented parent based on an incident
        # title. Quoted UI text is a hint; the selected source is hash-checked.
        lines=list(dict.fromkeys(line.strip() for line in quoted.splitlines() if len(line.strip())>=12))[:24]
        if lines and rm.ts_epoch is not None:
            parents=session.query(RawMessage,MessageDecision).outerjoin(MessageDecision,RawMessage.message_id==MessageDecision.message_id).filter(
                RawMessage.chat_name.in_(observations.chat_aliases(rm.chat_name)),
                RawMessage.text.in_(lines),RawMessage.ts_epoch<=rm.ts_epoch,
                RawMessage.ts_epoch>=rm.ts_epoch-7*86400,RawMessage.message_id!=rm.message_id).order_by(RawMessage.ts_epoch.desc()).limit(3).all()
            parent_ids={row.message_id for row,_ in parents}
            result=[row for row in result if row.get('message_id') not in parent_ids]
            result.extend({**_message_context_row(row,decision),'quoted_reply_parent':True} for row,decision in reversed(parents))
    return result


def _same_local_day(epoch_a: int | None, epoch_b: int | None) -> bool:
    if epoch_a is None or epoch_b is None:
        return False
    return (
        datetime.datetime.fromtimestamp(int(epoch_a), tz=BUILDING_TZ).date()
        == datetime.datetime.fromtimestamp(int(epoch_b), tz=BUILDING_TZ).date()
    )


def _has_recent_same_chat_elevator_context(
    session,
    rm: RawMessage,
    *,
    window_seconds: int = RECENT_CHAT_CONTEXT_WINDOW_SECONDS,
) -> bool:
    if rm.ts_epoch is None or not rm.chat_name:
        return False
    count = (
        session.query(func.count(MessageDecision.message_id))
        .join(RawMessage, RawMessage.message_id == MessageDecision.message_id)
        .filter(
            RawMessage.message_id != rm.message_id,
            RawMessage.chat_name == rm.chat_name,
            RawMessage.ts_epoch.isnot(None),
            RawMessage.ts_epoch <= int(rm.ts_epoch),
            RawMessage.ts_epoch >= int(rm.ts_epoch) - int(window_seconds),
            MessageDecision.is_issue.is_(True),
            MessageDecision.category == "elevator",
        )
        .scalar()
        or 0
    )
    return bool(count)


def _has_recent_days_same_chat_elevator_context(session, rm: RawMessage) -> bool:
    if rm.ts_epoch is None or not rm.chat_name:
        return False
    start_epoch = int(rm.ts_epoch) - RECENT_CHAT_CONTEXT_DAYS * 86400
    count = (
        session.query(func.count(MessageDecision.message_id))
        .join(RawMessage, RawMessage.message_id == MessageDecision.message_id)
        .filter(
            RawMessage.message_id != rm.message_id,
            RawMessage.chat_name == rm.chat_name,
            RawMessage.ts_epoch.isnot(None),
            RawMessage.ts_epoch <= int(rm.ts_epoch),
            RawMessage.ts_epoch >= start_epoch,
            MessageDecision.is_issue.is_(True),
            MessageDecision.category == "elevator",
        )
        .scalar()
        or 0
    )
    return bool(count)


def _elevator_merge_window_seconds(asset: str | None, continuation_event: bool) -> int:
    if not continuation_event:
        return ELEVATOR_SILENCE_GAP_SECONDS
    return ELEVATOR_CONTINUATION_MAX_SECONDS


def _can_merge_elevator_follow_up(
    *,
    rm: RawMessage,
    candidate: Incident,
    asset: str | None,
    continuation_event: bool,
    recent_same_chat_elevator: bool,
) -> bool:
    if rm.ts_epoch is None or candidate.last_ts_epoch is None:
        return True
    delta = int(rm.ts_epoch) - int(candidate.last_ts_epoch)
    if delta < 0:
        return False
    merge_window_seconds = _elevator_merge_window_seconds(asset, continuation_event)
    if delta > merge_window_seconds:
        return False
    if not continuation_event:
        return True
    if delta <= ELEVATOR_SILENCE_GAP_SECONDS:
        return True
    if asset is None:
        return _same_local_day(rm.ts_epoch, candidate.last_ts_epoch)
    if _same_local_day(rm.ts_epoch, candidate.last_ts_epoch):
        return True
    return recent_same_chat_elevator


def _upsert_witness(session, incident_id: str, sender_hash: str):
    if not sender_hash:
        return
    with session.no_autoflush:
        exists = any(
            isinstance(row, IncidentWitness) and row.incident_id == incident_id and row.sender_hash == sender_hash
            for row in session.new
        )
        if not exists:
            exists = session.query(IncidentWitness).filter(
                IncidentWitness.incident_id == incident_id,
                IncidentWitness.sender_hash == sender_hash,
            ).first()
    if not exists:
        session.add(IncidentWitness(incident_id=incident_id, sender_hash=sender_hash))


def _recompute_witness_count(session, incident_id: str) -> int:
    count = session.query(func.count(IncidentWitness.id)).filter(IncidentWitness.incident_id == incident_id).scalar() or 0
    incident = session.get(Incident, incident_id)
    if incident:
        incident.witness_count = int(count)
    return int(count)


def _attach_proof(inc: Incident, message_id: str):
    refs = [ref for ref in (inc.proof_refs or "").split(",") if ref.strip()]
    if message_id not in refs:
        refs.append(message_id)
    inc.proof_refs = ",".join(refs[:3])


def _find_incident_by_id(session, incident_id: str) -> Incident | None:
    with session.no_autoflush:
        incident = session.get(Incident, incident_id)
        if incident:
            return incident
        for row in session.new:
            if isinstance(row, Incident) and row.incident_id == incident_id:
                return row
    return None


def _create_incident(session, cat: str, asset: str | None, rm: RawMessage, title: str, summary: str, severity: int, status: str, confidence: int, needs_review: bool) -> Incident:
    incident_id = _inc_id(cat, asset, rm.ts_iso, title)
    existing = _find_incident_by_id(session, incident_id)
    if existing:
        _attach_proof(existing, rm.message_id)
        _upsert_witness(session, incident_id, rm.sender_hash)
        _recompute_witness_count(session, incident_id)
        existing.updated_at = _now_iso()
        existing.confidence = max(int(existing.confidence or 0), confidence)
        existing.needs_review = bool(existing.needs_review or needs_review)
        if status == "closed":
            existing.status = "closed"
            existing.end_ts = existing.end_ts or rm.ts_iso
            existing.end_ts_epoch = existing.end_ts_epoch or rm.ts_epoch
        return existing

    inc = Incident(
        incident_id=incident_id,
        category=cat,
        asset=asset,
        severity=severity,
        status=status,
        start_ts=rm.ts_iso,
        start_ts_epoch=rm.ts_epoch,
        end_ts=None,
        end_ts_epoch=None,
        last_ts_epoch=rm.ts_epoch,
        title=title[:240],
        summary=summary[:2000],
        proof_refs=rm.message_id,
        report_count=1,
        witness_count=0,
        confidence=confidence,
        needs_review=needs_review,
        updated_at=_now_iso(),
    )
    session.add(inc)
    _upsert_witness(session, incident_id, rm.sender_hash)
    _recompute_witness_count(session, incident_id)
    return inc


def _elevator_title_is_status_only(title: str | None) -> bool:
    clean = _clean_source_text(title).casefold()
    if not clean:
        return False
    return any(
        token in clean
        for token in (
            "mechanic",
            "repair",
            "status update",
            "functioning",
            "working",
            "back to one",
        )
    )


def _maybe_promote_elevator_incident_identity(inc: Incident, *, title: str | None, asset: str | None, event_type: str | None) -> None:
    if inc.category != "elevator":
        return
    if asset == "elevator_both" and inc.asset != "elevator_both":
        inc.asset = "elevator_both"
        if title and event_type in {"outage", "still_out"}:
            inc.title = title[:240]
        return
    if not inc.asset and asset in {"elevator_north", "elevator_south"} and event_type in {"outage", "still_out"}:
        inc.asset = asset
        if title and _elevator_title_is_status_only(inc.title):
            inc.title = title[:240]
        return
    if title and event_type in {"outage", "still_out"} and _elevator_title_is_status_only(inc.title):
        inc.title = title[:240]


def _update_incident(
    session,
    inc: Incident,
    rm: RawMessage,
    summary: str,
    severity: int,
    confidence: int,
    needs_review: bool,
    *,
    title: str | None = None,
    asset: str | None = None,
    event_type: str | None = None,
):
    _attach_proof(inc, rm.message_id)
    if rm.ts_epoch is not None:
        if inc.start_ts_epoch is None or int(rm.ts_epoch) < int(inc.start_ts_epoch):
            inc.start_ts_epoch = rm.ts_epoch
            inc.start_ts = rm.ts_iso or inc.start_ts
        if inc.last_ts_epoch is None or int(rm.ts_epoch) > int(inc.last_ts_epoch):
            inc.last_ts_epoch = rm.ts_epoch
    inc.updated_at = _now_iso()
    inc.needs_review = inc.needs_review or needs_review
    inc.severity = max(int(inc.severity or 2), severity)
    inc.report_count = int(inc.report_count or 0) + 1
    inc.confidence = max(int(inc.confidence or 0), confidence)
    _maybe_promote_elevator_incident_identity(inc, title=title, asset=asset, event_type=event_type)
    if inc.category == "laundry" and not inc.asset and explicit_laundry_asset(rm.text or "") == asset:
        # A terse follow-up may have opened a generic laundry incident first.
        # Promote it only when this message explicitly names one machine.
        inc.asset = asset
    if summary and summary not in (inc.summary or ""):
        inc.summary = (inc.summary + " | " + summary)[:2000]
    _upsert_witness(session, inc.incident_id, rm.sender_hash)
    _recompute_witness_count(session, inc.incident_id)


def _rule_choice(rules: dict | None) -> dict | None:
    rules = rules or {}
    if not rules.get("is_issue"):
        return None
    return {
        "is_issue": True,
        "signal_type": "report",
        "category": rules.get("category"),
        "asset": rules.get("asset"),
        "event_type": rules.get("event_type") or (
            "restore" if rules.get("kind") == "restore" else "outage" if rules.get("kind") == "outage" else "new_issue"
        ),
        "severity": int(rules.get("severity", 2)),
        "confidence": 85 if rules.get("kind") in {"outage", "restore"} else 75,
        "title": rules.get("title") or "Issue",
        "summary": rules.get("summary") or "",
        "close_incident": rules.get("kind") == "restore",
        "needs_review": False,
        "preserve_issue": bool(rules.get("preserve_issue")),
        "preserve_event_type": bool(rules.get("preserve_event_type")),
    }


def _normalized_llm_choice(llm: dict | None) -> dict | None:
    if not isinstance(llm, dict):
        return None
    out = dict(llm)
    out.setdefault("is_issue", False)
    out.setdefault("signal_type", "discussion")
    out.setdefault("category", "other")
    out.setdefault("asset", None)
    out.setdefault("event_type", "non_issue")
    out.setdefault("severity", 2)
    out.setdefault("confidence", 50)
    out.setdefault("title", "")
    out.setdefault("summary", "")
    out.setdefault("refers_to_open_incident", False)
    out.setdefault("close_incident", False)
    out.setdefault("needs_review", False)
    return out


def _normalize_explicit_asset_from_text(text: str, choice: dict | None) -> dict | None:
    if not isinstance(choice, dict):
        return choice
    category = choice.get("category")
    if category == "laundry":
        explicit_asset = explicit_laundry_asset(text or "")
        if not explicit_asset:
            return choice
        normalized = dict(choice)
        normalized["asset"] = explicit_asset
        return normalized
    if category != "elevator":
        return choice
    explicit_asset = explicit_elevator_asset(text or "")
    normalized = dict(choice)
    if explicit_asset:
        normalized["asset"] = explicit_asset
    elif normalized.get("asset"):
        # Keep the category from context, but avoid overstating which elevator
        # failed unless the message itself makes that explicit.
        normalized["asset"] = None
    return normalized


def _strip_source_report_prefix(value: str) -> str:
    clean = _clean_source_text(value)
    stripped = SOURCE_REPORT_PREFIX_RE.sub("", clean)
    if stripped != clean and stripped:
        return stripped[:1].upper() + stripped[1:]
    return clean


def _line_looks_like_contact(line: str, *, previous_line: str = "", next_line: str = "") -> bool:
    clean = _clean_source_text(line)
    if not clean:
        return True
    if SOURCE_PHONE_RE.fullmatch(clean) or SOURCE_EMAIL_RE.fullmatch(clean):
        return True
    if SOURCE_UNIT_LINE_RE.fullmatch(clean):
        return True
    if SOURCE_TIME_LINE_RE.fullmatch(clean):
        return True
    if next_line and (SOURCE_PHONE_RE.search(next_line) or SOURCE_EMAIL_RE.search(next_line)):
        return True
    if SOURCE_CONTACT_LINE_RE.fullmatch(clean) and not SOURCE_ISSUE_KEYWORD_RE.search(clean):
        return True
    return False


def _clean_source_text(value: str | None) -> str:
    clean = (value or "").replace("\u202f", " ").replace("\u200e", "").replace("\u200f", "")
    clean = clean.replace("\u2018", "'").replace("\u2019", "'").replace("\u201c", '"').replace("\u201d", '"')
    clean = SOURCE_EMAIL_RE.sub("", clean)
    clean = SOURCE_PHONE_RE.sub("", clean)
    clean = re.sub(r"\b(?:image|video|audio|sticker|gif|document)\s+omitted\b", "", clean, flags=re.IGNORECASE)
    clean = SOURCE_LEADING_PERSON_RE.sub("", clean)
    clean = SOURCE_PERSON_ACTION_RE.sub("", clean)
    clean = SOURCE_AS_PER_PERSON_RE.sub("", clean)
    redacted_names = (
        os.environ.get("SOURCE_REDACT_NAMES")
        or os.environ.get("PUBLIC_REDACT_NAMES")
        or ",".join(SOURCE_DEFAULT_REDACTED_NAMES)
    )
    for name in [item.strip() for item in redacted_names.split(",") if item.strip()]:
        clean = re.sub(rf"\b{re.escape(name)}\b", "Someone", clean, flags=re.IGNORECASE)
    clean = re.sub(r"\s+([.,;:!?])", r"\1", clean)
    clean = re.sub(r"\s{2,}", " ", clean)
    return clean.strip(" \t\r\n,;:-")


def _capitalize_sentence_starts(value: str) -> str:
    clean = value.strip()
    if not clean:
        return clean

    def repl(match: re.Match[str]) -> str:
        return f"{match.group(1)}{match.group(2).upper()}"

    return re.sub(r"(^|[.!?]\s+)([a-z])", repl, clean)


def _normalize_source_summary(value: str) -> str:
    clean = _strip_source_report_prefix(value)
    clean = re.sub(r"\s*[:;]-?\)\s*", " ", clean)
    clean = re.sub(r"\s*[:;]-?\(\s*", " ", clean)
    clean = re.sub(r"!{2,}", ".", clean)
    clean = re.sub(r"\?{2,}", "?", clean)
    clean = re.sub(r"\.\s+again\.", " again.", clean, flags=re.IGNORECASE)
    clean = re.sub(r"\.\s+for the millionth time\.", " for the millionth time.", clean, flags=re.IGNORECASE)
    clean = re.sub(r"\s+([.,;:!?])", r"\1", clean)
    clean = re.sub(r"\s{2,}", " ", clean).strip(" ,;:-")
    clean = _capitalize_sentence_starts(clean)
    if clean and clean[-1] not in ".!?":
        clean += "."
    return clean


def _source_summary_from_text(text: str | None) -> str:
    raw_lines = [
        _clean_source_text(line)
        for line in str(text or "").splitlines()
        if _clean_source_text(line)
    ]
    lines: list[str] = []
    for idx, line in enumerate(raw_lines):
        previous_line = raw_lines[idx - 1] if idx > 0 else ""
        next_line = raw_lines[idx + 1] if idx + 1 < len(raw_lines) else ""
        if _line_looks_like_contact(line, previous_line=previous_line, next_line=next_line):
            continue
        lines.append(line)

    if not lines:
        return ""

    joined_parts: list[str] = []
    for line in lines:
        if joined_parts and joined_parts[-1] and joined_parts[-1][-1] not in ".!?":
            joined_parts[-1] = joined_parts[-1] + "."
        joined_parts.append(line)
    return _truncate_source_summary(_normalize_source_summary(" ".join(joined_parts)))


def _source_elevator_only_fragment_summary(text: str | None, source_summary: str, choice: dict | None) -> str:
    if not isinstance(choice, dict) or choice.get("category") != "elevator":
        return ""
    clean = _clean_source_text(text)
    if not clean:
        return ""
    match = SOURCE_ELEVATOR_ONLY_FRAGMENT_RE.search(clean)
    if not match:
        return ""
    asset = (match.group("asset_before") or match.group("asset_after") or "").casefold()
    if not asset:
        asset_value = str(choice.get("asset") or "")
        asset = "north" if asset_value == "elevator_north" else "south" if asset_value == "elevator_south" else ""
    label = f"{asset} lift" if asset else "elevator"
    lowered = clean.casefold()
    if SOURCE_ELEVATOR_WORKING_RE.search(clean):
        return _normalize_source_summary(f"Only the {label} is reported working now.")
    if SOURCE_ELEVATOR_AFFECTED_RE.search(clean):
        return _normalize_source_summary(f"Only the {label} is reported affected now.")
    if SOURCE_FIRST_PERSON_HEDGE_RE.search(clean) or len(source_summary.split()) <= 7 or "only" in lowered:
        return _normalize_source_summary(
            f"Status update mentions only the {label} now; unclear whether the {label} is working or affected."
        )
    return ""


def _source_summary_needs_review(text: str | None, choice: dict | None) -> bool:
    if not isinstance(choice, dict) or choice.get("category") != "elevator":
        return False
    clean = _clean_source_text(text)
    if not SOURCE_ELEVATOR_ONLY_FRAGMENT_RE.search(clean):
        return False
    return not (SOURCE_ELEVATOR_WORKING_RE.search(clean) or SOURCE_ELEVATOR_AFFECTED_RE.search(clean))


def _sensitive_interpersonal_security_needs_review(text: str | None, choice: dict | None) -> bool:
    if not isinstance(choice, dict) or not choice.get("is_issue") or choice.get("category") != "security_access":
        return False
    return bool(SENSITIVE_INTERPERSONAL_SECURITY_RE.search(_clean_source_text(text)))


def _truncate_source_summary(value: str, *, limit: int = 320) -> str:
    clean = value.strip()
    if len(clean) <= limit:
        return clean
    truncated = clean[: limit - 1].rstrip()
    sentence_end = max(truncated.rfind("."), truncated.rfind("!"), truncated.rfind("?"))
    if sentence_end >= 80:
        return truncated[: sentence_end + 1].strip()
    return truncated.rstrip(" ,;:-") + "..."


def _fact_safe_summary(text: str | None, choice: dict | None, rules: dict | None) -> str:
    condition = building_condition_presentation(text or "")
    if condition and condition.get("kind") in {"stairwell_smoke", "smoke_report"}:
        # Keep personal health disclosures in the private source, not the
        # generated environmental-condition summary.
        return condition["summary"]
    source_summary = _source_summary_from_text(text)
    elevator_fragment_summary = _source_elevator_only_fragment_summary(text, source_summary, choice)
    if elevator_fragment_summary:
        return _truncate_source_summary(elevator_fragment_summary)
    if source_summary:
        return source_summary
    rule_summary = _normalize_source_summary((rules or {}).get("summary") or "")
    if rule_summary:
        return _truncate_source_summary(rule_summary)
    return _truncate_source_summary(_normalize_source_summary((choice or {}).get("summary") or ""))


def _should_use_llm(text: str, rules: dict) -> bool:
    if observations.required():
        return True
    mode = (LLM_MODE or "uncertain").lower().strip()
    if mode in {"", "off", "false", "0"}:
        return False
    if mode in {"all", "supervised"}:
        return bool((text or "").strip())
    if mode == "assist":
        return bool(rules.get("is_issue")) or should_call_llm(text or "", rules.get("is_issue", False), rules.get("kind", "nonissue"))
    return should_call_llm(text or "", rules.get("is_issue", False), rules.get("kind", "nonissue"))


def _llm_reviews_every_meaningful_message() -> bool:
    if observations.required():
        return True
    return (LLM_MODE or "uncertain").lower().strip() in {"all", "supervised"}


def _latest_issue_context(
    session,
    rm: RawMessage,
    *,
    max_age_seconds: int,
    categories: set[str] | None = None,
) -> tuple[MessageDecision, Incident | None] | None:
    if rm.ts_epoch is None or not rm.chat_name:
        return None
    query = (
        session.query(MessageDecision, RawMessage, Incident)
        .join(RawMessage, RawMessage.message_id == MessageDecision.message_id)
        .outerjoin(Incident, Incident.incident_id == MessageDecision.incident_id)
        .filter(
            RawMessage.message_id != rm.message_id,
            RawMessage.chat_name == rm.chat_name,
            RawMessage.ts_epoch.isnot(None),
            RawMessage.ts_epoch <= int(rm.ts_epoch),
            RawMessage.ts_epoch >= int(rm.ts_epoch) - int(max_age_seconds),
            MessageDecision.is_issue.is_(True),
        )
    )
    if categories:
        query = query.filter(MessageDecision.category.in_(sorted(categories)))
    row = query.order_by(RawMessage.ts_epoch.desc(), RawMessage.message_id.desc()).first()
    if not row:
        return None
    decision, _raw, incident = row
    return decision, incident


def _contextual_topic_followup_choice(session, rm: RawMessage) -> dict | None:
    """Resolve short follow-ups from the nearest issue, without elevator bleed."""
    text = (rm.text or "").strip()
    if not text:
        return None

    categories: set[str] | None = None
    max_age_seconds = 15 * 60
    title = "Building issue corroborated"
    summary = "Tenant corroborates the immediately preceding building issue."
    severity = 2

    if CONTEXTUAL_ELEVATOR_DIRECTION_RE.search(text):
        categories = {"elevator"}
        title = "Elevator direction performance update"
        summary = "Tenant reports the same elevator performance problem in the other direction."
        severity = 3
    elif CONTEXTUAL_LIMITED_FIRE_EGRESS_RE.search(text):
        categories = {"security_access"}
        title = "Limited functional fire-stair access"
        summary = "Tenant reports only one fire stair was functional."
        severity = 4
    elif CONTEXTUAL_REPLACEMENT_PROGRESS_RE.search(text):
        categories = {"fire_safety"}
        max_age_seconds = 4 * 3600
        title = "Stairwell fire-hose replacement update"
        summary = "Tenant reports apparent progress replacing the stairwell fire hoses."
        severity = 3
    elif not CONTEXTUAL_TOPIC_CONFIRMATION_RE.search(text):
        return None

    previous = _latest_issue_context(
        session,
        rm,
        max_age_seconds=max_age_seconds,
        categories=categories,
    )
    if previous is None:
        return None
    decision, incident = previous
    if incident is None or incident.status == "closed":
        return None
    category = str(decision.category or "other")
    asset = incident.asset
    if category == "fire_safety":
        asset = "stairwell_fire_hoses"
        if CONTEXTUAL_TOPIC_CONFIRMATION_RE.search(text):
            title = "Missing stairwell fire hoses corroborated"
            summary = "A second tenant corroborates the missing stairwell fire-hose concern."
            severity = 4
    return {
        "is_issue": True,
        "signal_type": "report",
        "category": category,
        "asset": asset,
        "event_type": "status_update",
        "severity": severity,
        "confidence": 88,
        "title": title,
        "summary": summary,
        "refers_to_open_incident": True,
        "close_incident": False,
        "needs_review": False,
        "preserve_issue": True,
        "preserve_event_type": True,
        "target_incident_id": incident.incident_id,
    }


def _contextual_elevator_followup_choice(session, rm: RawMessage, rules: dict) -> dict | None:
    if rm.ts_epoch is None or not rm.chat_name:
        return None
    recent_elevator_context = _has_recent_same_chat_elevator_context(session, rm)

    text = rm.text or ""
    if CONTEXTUAL_QUESTION_RE.search(text):
        return None
    if HISTORICAL_ELEVATOR_REFERENCE.search(text) and not CURRENT_STATE_REFERENCE.search(text):
        return None
    if CONTEXTUAL_HYPOTHETICAL_RE.search(text):
        return None
    if (
        CONTEXTUAL_NON_ELEVATOR_TOPIC_RE.search(text)
        and rules.get("is_issue")
        and rules.get("category") != "elevator"
        and not text_explicitly_supports_category(text, "elevator")
    ):
        return None
    if CONTEXTUAL_ELEVATOR_RESTORE_RE.search(elevator_restoration_text(text)):
        extended_restore_context = _has_recent_same_chat_elevator_context(
            session,
            rm,
            window_seconds=RECENT_RELATED_CONTEXT_DAYS * 86400,
        )
        if not recent_elevator_context and not extended_restore_context:
            return None
        cautious_restore = bool(CONTEXTUAL_RESTORE_CAUTION_RE.search(text))
        return {
            "is_issue": True,
            "signal_type": "report",
            "category": "elevator",
            "asset": explicit_elevator_asset(text),
            "event_type": "status_update" if cautious_restore else "restore",
            "severity": 3 if cautious_restore else 2,
            "confidence": 82,
            "title": "Elevator working update" if cautious_restore else "Elevator restored",
            "summary": (
                "Tenant reports elevators working but cautions that the underlying problem may remain."
                if cautious_restore
                else "Tenant reports the recent elevator issue is resolved."
            ),
            "refers_to_open_incident": True,
            "close_incident": not cautious_restore,
            "needs_review": False,
            "preserve_event_type": cautious_restore,
        }

    if not recent_elevator_context:
        extended_context = _has_recent_same_chat_elevator_context(
            session,
            rm,
            window_seconds=RECENT_RELATED_CONTEXT_DAYS * 86400,
        )
        if not extended_context or not CONTEXTUAL_LONG_LOOKBACK_RE.search(text):
            return None

    if re.search(r"\b(?:it|elevator|lift)\s+was\s+going\s+to\s+the\s+basement\b", text, re.I) and re.search(r"\b(?:I\s+took|today|laundry)\b", text, re.I):
        return {"is_issue": True, "signal_type": "report", "category": "elevator", "asset": explicit_elevator_asset(text),
                "event_type": "status_update", "severity": 2, "confidence": 85,
                "title": "Basement ride observation", "summary": "A tenant reported successful rides to the basement; floor-call operation was not confirmed.",
                "refers_to_open_incident": True, "close_incident": False, "needs_review": False,
                "preserve_issue": True, "preserve_event_type": True}

    mechanism_update = bool(CONTEXTUAL_ELEVATOR_MECHANISM_RE.search(text))
    functional_defect = bool(ELEVATOR_FUNCTIONAL_DEFECT.search(text)) and not re.search(r"\b(?:I|we|you)\s+(?:can['’]?t|cannot|couldn['’]?t)\s+go\b", text, re.I)
    confirmed_outage = bool(CONTEXTUAL_CONFIRMED_OUTAGE.search(text)) and not (
        re.search(r"\b(?:last\s+night|yesterday|earlier)\b", text, re.I)
        and not CURRENT_STATE_REFERENCE.search(text)
    )
    # Resolve this narrow fragment only with same-chat elevator context. Mere
    # mechanic presence or a prediction of repair is not a fresh outage report.
    reduced_service_report = bool(re.fullmatch(
        r"\s*(?:only\s+(?:one|1)\s+(?:is\s+)?working|down\s+to\s+(?:one|1))"
        r"(?:\s+(?:now|today|currently)|\s+at\s+\d{1,2}(?::\d{2})?\s*(?:[ap]\.?m\.?)?)?[.!]?\s*",
        text, re.IGNORECASE,
    ))
    confirmation_update = bool(
        CONTEXTUAL_CONFIRMATION_RE.search(text)
        and _has_recent_same_chat_elevator_context(session, rm, window_seconds=15 * 60)
    )
    if CONTEXTUAL_ELEVATOR_OUTAGE_RE.search(text) or mechanism_update or confirmation_update or functional_defect or confirmed_outage:
        continuing_outage = bool(
            re.search(
                r"\b(?:still|again)\s+(?:out|down|dead|stuck|not\s+working)\b"
                r"|\b(?:out|down|dead|stuck)\s+again\b",
                text,
                re.IGNORECASE,
            )
        )
        return {
            "is_issue": True,
            "signal_type": "report",
            "category": "elevator",
            "asset": explicit_elevator_asset(text),
            "event_type": "new_issue" if functional_defect else "still_out" if continuing_outage else "outage" if reduced_service_report or confirmed_outage else "status_update",
            "severity": 4,
            "confidence": 78,
            "title": "Elevator outage update",
            "summary": "Tenant gives a follow-up about the recent elevator outage.",
            "refers_to_open_incident": True,
            "close_incident": False,
            "needs_review": bool((rules or {}).get("category") == "heat_hot_water"),
            "preserve_issue": True,
            "preserve_event_type": True,
        }
    return None


def _prune_incident_if_unreferenced(session, incident_id: str | None) -> None:
    if not incident_id:
        return
    if session.query(MessageDecision).filter(MessageDecision.incident_id == incident_id).count():
        return
    if session.query(ServiceRequestCase).filter(ServiceRequestCase.incident_id == incident_id).count():
        return
    jobs = session.query(FilingJob).filter(FilingJob.incident_id == incident_id).all()
    if any(job.state in {"claimed", "submitting", "submission_unknown", "submitted"} for job in jobs):
        return
    for job in jobs:
        job.state = "skipped"
        job.incident_id = None
        job.claimed_at = None
        job.updated_at = _now_iso()
        note = "auto-skipped because the source message was reclassified as non-issue"
        if note not in (job.notes or ""):
            job.notes = f"{job.notes} | {note}"[:2000] if job.notes else note
    for action in session.query(WatchdogAction).filter(WatchdogAction.related_incident_id == incident_id).all():
        action.related_incident_id = None
        action.status = "completed"
        action.updated_at = _now_iso()
        note = "Auto-completed after the source message was reclassified as non-issue."
        if note not in (action.detail or ""):
            action.detail = f"{action.detail} | {note}"[:2000] if action.detail else note
    session.flush()
    incident = session.get(Incident, incident_id)
    if incident is not None:
        session.delete(incident)


def _lock_authoritative_rule_state(rule_choice: dict | None, choice: dict | None) -> tuple[dict | None, bool]:
    """Do not let a model reframe an explicit outage, continuation, or restore."""
    if not rule_choice or not rule_choice.get("is_issue"):
        return choice, False

    rule_event_type = str(rule_choice.get("event_type") or "")
    preserve_issue = bool(rule_choice.get("preserve_issue"))
    preserve_event_type = bool(
        rule_choice.get("preserve_event_type") or rule_event_type in AUTHORITATIVE_RULE_EVENT_TYPES
    )
    if not preserve_issue and not preserve_event_type:
        return choice, False

    if not choice or not choice.get("is_issue"):
        locked = dict(rule_choice)
        locked["needs_review"] = True
        return locked, True

    locked = dict(choice)
    changed = False
    if preserve_issue:
        changed = changed or str(locked.get("category") or "") != str(rule_choice.get("category") or "")
        locked["is_issue"] = True
        locked["signal_type"] = "report"
        locked["category"] = rule_choice.get("category") or "other"
        if rule_choice.get("asset") is not None:
            locked["asset"] = rule_choice.get("asset")
    if preserve_event_type:
        rule_closes_incident = bool(rule_choice.get("close_incident")) or rule_event_type == "restore"
        changed = changed or (
            str(locked.get("event_type") or "") != rule_event_type
            or bool(locked.get("close_incident")) != rule_closes_incident
        )
        locked["event_type"] = rule_event_type
        locked["close_incident"] = rule_closes_incident
    if rule_choice.get("target_incident_id"):
        locked["target_incident_id"] = rule_choice.get("target_incident_id")
    if changed:
        # Preserve the rule's state, but surface the disagreement for the
        # private roster instead of silently trusting the model's override.
        if rule_choice.get("title"):
            locked["title"] = rule_choice.get("title")
        locked["needs_review"] = True
    return locked, changed


def _with_rule_state_lock(rule_choice: dict | None, choice: dict | None, source: str) -> tuple[dict | None, str]:
    locked, changed = _lock_authoritative_rule_state(rule_choice, choice)
    return locked, f"{source}_rule_state" if changed else source


def _merge_choices(rule_choice: dict | None, llm_choice: dict | None) -> tuple[dict | None, str]:
    if rule_choice and llm_choice and llm_choice.get("is_issue"):
        if rule_choice.get("category") == llm_choice.get("category"):
            merged = dict(rule_choice)
            merged["asset"] = llm_choice.get("asset") or rule_choice.get("asset")
            merged["event_type"] = llm_choice.get("event_type") or rule_choice.get("event_type")
            merged["severity"] = max(int(rule_choice.get("severity", 2)), int(llm_choice.get("severity", 2)))
            merged["confidence"] = max(int(rule_choice.get("confidence", 0)), int(llm_choice.get("confidence", 0)))
            merged["title"] = llm_choice.get("title") or rule_choice.get("title")
            merged["summary"] = llm_choice.get("summary") or rule_choice.get("summary")
            merged["close_incident"] = bool(rule_choice.get("close_incident") or llm_choice.get("close_incident"))
            merged["needs_review"] = bool(rule_choice.get("needs_review") or llm_choice.get("needs_review"))
            return _with_rule_state_lock(rule_choice, merged, "hybrid")

        if llm_choice.get("refers_to_open_incident") and int(llm_choice.get("confidence", 0)) >= 70:
            preferred = dict(llm_choice)
            preferred["needs_review"] = bool(preferred.get("needs_review", False))
            return _with_rule_state_lock(rule_choice, preferred, "hybrid_open_incident_context")

        preferred = llm_choice if int(llm_choice.get("confidence", 0)) >= 90 else rule_choice
        preferred = dict(preferred)
        preferred["needs_review"] = True
        return _with_rule_state_lock(rule_choice, preferred, "hybrid_disagreement")

    if rule_choice and llm_choice and not llm_choice.get("is_issue"):
        if (
            int(llm_choice.get("confidence", 0) or 0) >= NONISSUE_GUARDRAIL_CONFIDENCE
            and str(llm_choice.get("signal_type") or "").casefold() == "discussion"
            and not bool(llm_choice.get("refers_to_open_incident"))
        ):
            blocked = dict(llm_choice)
            blocked["is_issue"] = False
            blocked["category"] = "other"
            blocked["asset"] = None
            blocked["event_type"] = "non_issue"
            blocked["close_incident"] = False
            blocked["needs_review"] = True
            return _with_rule_state_lock(rule_choice, blocked, "guardrail_non_issue")
        chosen = dict(rule_choice)
        chosen["needs_review"] = True
        return _with_rule_state_lock(rule_choice, chosen, "rules_with_llm_disagreement")

    if llm_choice and llm_choice.get("is_issue"):
        chosen = dict(llm_choice)
        chosen["needs_review"] = bool(chosen.get("needs_review", False) or int(chosen.get("confidence", 0)) < 80)
        return _with_rule_state_lock(rule_choice, chosen, "llm")

    if rule_choice:
        return _with_rule_state_lock(rule_choice, dict(rule_choice), "rules")

    return _with_rule_state_lock(rule_choice, None, "none")


def _normalize_choice(choice: dict | None) -> dict | None:
    if not isinstance(choice, dict):
        return None
    normalized = dict(choice)
    is_issue = bool(normalized.get("is_issue"))
    event_type = str(normalized.get("event_type") or "")
    if not is_issue or event_type == "non_issue":
        normalized["is_issue"] = False
        normalized["signal_type"] = "discussion"
        normalized["category"] = "other"
        normalized["asset"] = None
        normalized["event_type"] = "non_issue"
        normalized["close_incident"] = False
        return normalized
    normalized["signal_type"] = "report"
    category = str(normalized.get("category") or "other")
    if category not in VALID_CATEGORIES:
        normalized["category"] = "other"
        normalized["needs_review"] = True
    return normalized


def _supports_chosen_category_from_text(text: str, choice: dict | None) -> bool:
    if not isinstance(choice, dict) or not choice.get("is_issue"):
        return False
    category = choice.get("category") or "other"
    if category == "elevator":
        return True
    if category == "other":
        return bool(SOURCE_COMMON_OTHER_ISSUE_RE.search(_clean_source_text(text)))
    return text_explicitly_supports_category(text, category)


def _unsupported_other_issue_guardrail(text: str, rule_choice: dict | None, chosen: dict | None) -> tuple[dict | None, str | None]:
    if not isinstance(chosen, dict) or not chosen.get("is_issue"):
        return None, None
    if rule_choice:
        return None, None
    if chosen.get("category") != "other":
        return None, None
    if _supports_chosen_category_from_text(text, chosen):
        return None, None

    blocked = {
        "is_issue": False,
        "signal_type": chosen.get("signal_type") or "discussion",
        "category": "other",
        "asset": None,
        "event_type": "non_issue",
        "severity": int(chosen.get("severity", 1) or 1),
        "confidence": int(chosen.get("confidence", 0) or 0),
        "title": chosen.get("title") or "",
        "summary": (chosen.get("summary") or "Blocked unsupported other-building issue classification.")[:2000],
        "close_incident": False,
        "needs_review": True,
    }
    return blocked, "guardrail_unsupported_other"


def _incident_similarity_tokens(value: str | None) -> set[str]:
    clean = _clean_source_text(value).casefold()
    tokens = set(re.findall(r"[a-z0-9]+", clean))
    stop = {
        "a",
        "an",
        "and",
        "are",
        "at",
        "from",
        "in",
        "is",
        "it",
        "my",
        "of",
        "on",
        "or",
        "reported",
        "the",
        "to",
        "was",
        "with",
    }
    return {token for token in tokens if len(token) > 2 and token not in stop}


def _can_merge_non_elevator_incident(candidate: Incident, *, category: str, title: str, summary: str) -> bool:
    if category != "other":
        return True
    existing = _incident_similarity_tokens(f"{candidate.title} {candidate.summary}")
    incoming = _incident_similarity_tokens(f"{title} {summary}")
    if not existing or not incoming:
        return False
    overlap = len(existing & incoming) / max(len(existing | incoming), 1)
    return overlap >= 0.25


def _non_issue_guardrail(text: str, rule_choice: dict | None, llm_choice: dict | None, chosen: dict | None) -> tuple[dict | None, str | None]:
    if not isinstance(chosen, dict) or not chosen.get("is_issue"):
        return None, None
    if rule_choice and rule_choice.get("preserve_issue"):
        return None, None
    if not isinstance(llm_choice, dict) or llm_choice.get("is_issue"):
        return None, None
    if bool(llm_choice.get("refers_to_open_incident")):
        return None, None
    if int(llm_choice.get("confidence", 0) or 0) < NONISSUE_GUARDRAIL_CONFIDENCE:
        return None, None
    if _supports_chosen_category_from_text(text, chosen):
        return None, None

    blocked = {
        "is_issue": False,
        "signal_type": llm_choice.get("signal_type") or "discussion",
        "category": "other",
        "asset": None,
        "event_type": "non_issue",
        "severity": int(llm_choice.get("severity", 1) or 1),
        "confidence": int(llm_choice.get("confidence", 0) or 0),
        "title": llm_choice.get("title") or "",
        "summary": llm_choice.get("summary") or "",
        "close_incident": False,
        "needs_review": True,
    }
    if rule_choice:
        blocked["summary"] = (blocked["summary"] or f"Blocked unsupported {rule_choice.get('category') or 'issue'} classification.")[:2000]
    return blocked, "guardrail_non_issue"


def _should_request_review(rule_choice: dict | None, llm_choice: dict | None, llm_called: bool) -> bool:
    if not llm_called or not llm_choice:
        return False
    if llm_choice.get('review_status')=='error' and llm_choice.get('review_error') in {'insufficient_quota','authentication'}:
        return False  # A second model cannot repair an account billing failure.
    if llm_choice.get("needs_review"):
        return True
    if rule_choice and llm_choice and llm_choice.get("is_issue") and rule_choice.get("category") != llm_choice.get("category"):
        return True
    if rule_choice and llm_choice and not llm_choice.get("is_issue"):
        return True
    if llm_choice.get("is_issue") and int(llm_choice.get("confidence", 0)) < 80:
        return True
    return False


def _forced_nonreport_choice(rules: dict, llm_choice: dict | None) -> tuple[dict | None, str | None]:
    reason = str((rules or {}).get("nonreport_reason") or "").strip()
    if not reason:
        return None, None
    choice = {
        "is_issue": False,
        "signal_type": "discussion",
        "category": "other",
        "asset": None,
        "event_type": "non_issue",
        "severity": 1,
        "confidence": max(95, int((llm_choice or {}).get("confidence", 0) or 0)),
        "title": (llm_choice or {}).get("title") or "",
        "summary": (llm_choice or {}).get("summary") or "",
        "close_incident": False,
        "needs_review": False,
    }
    if reason == "unconfirmed_condition":
        choice["needs_review"] = True
    return _normalize_choice(choice), f"guardrail_{reason}"


def _pick_decision(session, rm: RawMessage, *, require_model_review: bool = False) -> tuple[dict | None, dict, dict | None, str]:
    rules = classify_rules(rm.text)
    from packages.tasker_capture import LIVE_CAPTURE_SOURCES
    if observations.required() and rm.source in LIVE_CAPTURE_SOURCES and not require_model_review:
        exact = observations.deterministic_live_observation(rm.text or '')
        if exact:
            choice={**observations.decision_fields(exact),'observation':exact,
                    'severity':4 if exact['state']=='outage' else 1,'confidence':100,
                    'review_status':'completed','review_method':'exact_statement_rule_v1'}
            return choice,rules,None,'source_exact_statement'
    forced_nonreport, forced_source = _forced_nonreport_choice(rules, None)
    if forced_nonreport is not None and not _llm_reviews_every_meaningful_message():
        # Deterministic reference/advisory guards are authoritative.  Return
        # early outside full-review mode. Full-export audits still require
        # actual model provenance; the same guard is reapplied below before
        # any model choice can become a current building event.
        return forced_nonreport, rules, None, forced_source or "guardrail_nonreport"
    rule_choice = _rule_choice(rules)
    reviewed_nonissue = bool(not rule_choice and REVIEWED_NONISSUE_CONTEXT_RE.search(rm.text or ""))
    context_choice = _contextual_topic_followup_choice(session, rm) or _contextual_elevator_followup_choice(session, rm, rules)
    # Context resolves fragments; it must never downgrade an explicit current
    # outage to a generic update merely because it starts with 'Yeah'.
    if rule_choice and rule_choice.get("event_type") in {"outage", "still_out"}:
        context_choice = None
    if context_choice and (
        not rule_choice
        or (rule_choice.get("category") == "heat_hot_water" and context_choice.get("category") == "elevator")
        or (
            rule_choice.get("category") == "security_access"
            and context_choice.get("category") == "elevator"
            and CONTEXTUAL_ELEVATOR_MECHANISM_RE.search(rm.text or "")
        )
        or (
            rule_choice.get("category") == "elevator"
            and context_choice.get("category") == "elevator"
            and context_choice.get("preserve_event_type")
        )
    ):
        # Full-export review mode still sends deterministic follow-ups to the
        # model, while retaining the contextual choice as the rules baseline.
        if not _llm_reviews_every_meaningful_message():
            return context_choice, rules, None, "rules_context"
        rule_choice = context_choice
    llm = None
    open_incidents = _open_incidents_context(session, rm)
    recent_related = _recent_related_context(session, rm)
    recent_chat = _recent_chat_context(session, rm)
    if observations.required():
        recent_chat = [*recent_chat, {'target_metadata': {'message_id':rm.message_id,'timestamp':rm.ts_iso,'epoch':rm.ts_epoch}}]
    if _should_use_llm(rm.text or "", rules):
        llm = llm_classify_message(
            rm.text or "",
            open_incidents=open_incidents,
            recent_related=recent_related,
            recent_chat=recent_chat,
        )
    llm_choice = _normalize_explicit_asset_from_text(rm.text or "", _normalized_llm_choice(llm))
    if observations.required():
        # Use the checked source interpretation throughout the pipeline. Legacy
        # rule locks and incident-title inference must not overwrite it later.
        if _should_request_review(rule_choice, llm_choice, llm is not None):
            reviewed = _normalized_llm_choice(llm_review_decision(
                rm.text or '', rule_choice, llm_choice, open_incidents=open_incidents,
                recent_related=recent_related, recent_chat=recent_chat))
            if reviewed and reviewed.get('review_status') == 'completed':
                return reviewed, rules, reviewed, 'source_review'
        return llm_choice, rules, llm_choice, 'source_model'
    forced_nonreport, forced_source = _forced_nonreport_choice(rules, llm_choice)
    if forced_nonreport is not None:
        return forced_nonreport, rules, llm_choice, forced_source or "guardrail_nonreport"
    if _should_request_review(rule_choice, llm_choice, llm is not None):
        review_choice = _normalize_explicit_asset_from_text(
            rm.text or "",
            _normalized_llm_choice(
            llm_review_decision(
                rm.text or "",
                rule_choice,
                llm_choice,
                open_incidents=open_incidents,
                recent_related=recent_related,
                recent_chat=recent_chat,
            )
            ),
        )
        if review_choice is not None:
            review_choice["needs_review"] = bool(
                review_choice.get("needs_review", False) or int(review_choice.get("confidence", 0)) < 80
            )
            review_choice = _normalize_choice(review_choice)
            review_choice, rule_state_locked = _lock_authoritative_rule_state(rule_choice, review_choice)
            guarded_choice, guarded_source = _non_issue_guardrail(rm.text or "", rule_choice, llm_choice, review_choice)
            if guarded_choice is not None:
                return guarded_choice, rules, llm_choice, guarded_source or "guardrail_non_issue"
            if reviewed_nonissue:
                return _normalize_choice({
                    "is_issue": False,
                    "signal_type": "discussion",
                    "category": "other",
                    "asset": None,
                    "event_type": "non_issue",
                    "severity": 1,
                    "confidence": 95,
                    "title": "",
                    "summary": "",
                    "close_incident": False,
                    "needs_review": False,
                }), rules, llm_choice, "guardrail_reviewed_non_issue"
            return review_choice, rules, llm_choice, "review_rule_state" if rule_state_locked else "review"

    chosen, chosen_source = _merge_choices(rule_choice, llm_choice)
    if llm_choice and llm_choice.get("review_status") == "error":
        chosen = dict(chosen or llm_choice)
        chosen["needs_review"] = True
        if not rule_choice:
            chosen_source = "model_review_error"
    chosen = _normalize_explicit_asset_from_text(rm.text or "", _normalize_choice(chosen))
    guarded_choice, guarded_source = _unsupported_other_issue_guardrail(rm.text or "", rule_choice, chosen)
    if guarded_choice is not None:
        return guarded_choice, rules, llm_choice, guarded_source or "guardrail_unsupported_other"
    guarded_choice, guarded_source = _non_issue_guardrail(rm.text or "", rule_choice, llm_choice, chosen)
    if guarded_choice is not None:
        return guarded_choice, rules, llm_choice, guarded_source or "guardrail_non_issue"
    if reviewed_nonissue:
        return _normalize_choice({
            "is_issue": False,
            "signal_type": "discussion",
            "category": "other",
            "asset": None,
            "event_type": "non_issue",
            "severity": 1,
            "confidence": 95,
            "title": "",
            "summary": "",
            "close_incident": False,
            "needs_review": False,
        }), rules, llm_choice, "guardrail_reviewed_non_issue"
    return chosen, rules, llm_choice, chosen_source


def _record_decision(session, rm: RawMessage, rules: dict, llm_choice: dict | None, chosen: dict | None, chosen_source: str, incident_id: str | None):
    row = session.get(MessageDecision, rm.message_id) or MessageDecision(message_id=rm.message_id)
    if observations.required():
        try:prior=json.loads(row.final_json or '{}')
        except (ValueError,TypeError):prior={}
        chosen=dict(chosen or {})
        # A retry of archived evidence is still history, even when the primary
        # provider has recovered. Only a genuinely new source can be current.
        if prior.get('historical_audit'):chosen['historical_audit']=True
        if prior.get('recovery_prior_filing'):chosen['recovery_prior_filing']=True
        if prior.get('alias_of'):chosen['alias_of']=prior['alias_of']
    previous_incident_id = row.incident_id
    row.incident_id = incident_id
    row.created_at = _now_iso()
    row.chosen_source = chosen_source
    row.is_issue = bool(chosen and chosen.get("is_issue"))
    row.category = chosen.get("category") if chosen else None
    row.event_type = chosen.get("event_type") if chosen else None
    row.confidence = int((chosen or {}).get("confidence", 0) or 0)
    row.needs_review = bool((chosen or {}).get("needs_review", False))
    row.rules_json = json.dumps(rules or {}, ensure_ascii=False)
    row.llm_json = json.dumps(llm_choice or {}, ensure_ascii=False)
    row.final_json = json.dumps(chosen or {}, ensure_ascii=False)
    persisted = session.merge(row)
    session.flush()
    if previous_incident_id and previous_incident_id != incident_id:
        _prune_incident_if_unreferenced(session, previous_incident_id)
    incident = session.get(Incident, incident_id) if incident_id else None
    persisted.auto_file_candidate = bool(incident and incident_is_auto_eligible(incident))


def classify_and_upsert_incident(session, rm: RawMessage, *, allow_filing_job: bool = True, require_model_review: bool = False) -> str:
    existing_decision = session.get(MessageDecision, rm.message_id)
    existing_incident = (
        session.get(Incident, existing_decision.incident_id)
        if existing_decision and existing_decision.incident_id
        else None
    )
    replacing_closure = bool(existing_decision and existing_decision.event_type == "restore"
                             and existing_incident and existing_incident.status == "closed"
                             and existing_incident.end_ts_epoch == rm.ts_epoch)
    if observations.required():
        from packages.whatsapp.media import attachment_context
        if attachment_context(rm.attachments).get('message_context',{}).get('text_complete') is False:
            _record_decision(session,rm,{},None,{'is_issue':False,'needs_review':True,
                'capture_review':{'state':'incomplete','source_sha256':observations.source_hash(rm.text or '')}},'incomplete_capture',None)
            return ''
        if rm.ts_epoch is not None:
            previous_captures=session.query(RawMessage,MessageDecision).join(MessageDecision,RawMessage.message_id==MessageDecision.message_id).filter(
                RawMessage.message_id!=rm.message_id,RawMessage.sender_hash==rm.sender_hash,
                RawMessage.chat_name.in_(observations.chat_aliases(rm.chat_name)),
                RawMessage.ts_epoch>=rm.ts_epoch-120,RawMessage.ts_epoch<=rm.ts_epoch+120).all()
            for partial,decision in previous_captures:
                final=json.loads(decision.final_json or '{}');capture=final.get('capture_review') or {}
                if (capture.get('state') in {'incomplete','suspected_incomplete'}
                        and capture.get('source_sha256')==observations.source_hash(partial.text)
                        and len(rm.text)>len(partial.text) and rm.text.startswith(partial.text)):
                    final['capture_review']={**capture,'state':'superseded','full_message_id':rm.message_id,'full_source_sha256':observations.source_hash(rm.text)}
                    decision.final_json=json.dumps(final);decision.needs_review=False
    if is_media_placeholder_text(rm.text):
        media_pending = observations.required()
        media_choice = {'is_issue':False, 'signal_type':'non_issue', 'category':'other',
                        'needs_review':True, 'media_review':{'state':'pending' if rm.attachments else 'unavailable',
                        'source_sha256':observations.source_hash(rm.text or ''),
                        'attachments_sha256':observations.source_hash(rm.attachments or '')}} if media_pending else None
        _record_decision(
            session,
            rm,
            {"kind": "media_placeholder", "is_issue": False},
            None,
            media_choice,
            "media_review_required" if media_pending else "media_placeholder",
            None,
        )
        return ""

    chosen, rules, llm_choice, chosen_source = _pick_decision(session, rm, require_model_review=require_model_review)
    if observations.required():
        candidate = (chosen or {}).get('observation') or (llm_choice or {}).get('observation')
        if isinstance(candidate,dict):
            candidate={**candidate,'needs_review':bool(candidate.get('needs_review') or (chosen or {}).get('needs_review') or (llm_choice or {}).get('needs_review'))}
        bound = observations.bind(candidate, rm.text or '', source_attachments=rm.attachments)
        if bound['review_status'] == 'completed':
            chosen = {**(chosen or llm_choice or {}), **observations.decision_fields(bound), 'observation': bound}
            if bound['category']=='laundry':
                chosen['asset']=explicit_laundry_asset(rm.text or '')
            chosen_source = 'source_observation'
        else:
            chosen = {**(chosen or {}), 'needs_review': True, 'observation': bound}
            chosen_source = 'source_observation_pending'
    incident = None

    if chosen and chosen.get("is_issue") and chosen.get("signal_type") == "report":
        chosen = dict(chosen)
        chosen["summary"] = chosen["observation"]["public_summary"] if observations.required() and (chosen.get("observation") or {}).get("review_status") == "completed" else _fact_safe_summary(rm.text or "", chosen, rules)
        cat = chosen.get("category") or "other"
        asset = chosen.get("asset")
        event_type = chosen.get("event_type") or "new_issue"
        severity = int(chosen.get("severity", 2))
        confidence = int(chosen.get("confidence", 70))
        title = (chosen.get("title") or "Issue")[:240]
        summary = (chosen.get("summary") or "")[:2000]
        needs_review = bool(
            chosen.get("needs_review", False)
            or _source_summary_needs_review(rm.text or "", chosen)
            or _sensitive_interpersonal_security_needs_review(rm.text or "", chosen)
        )
        chosen["needs_review"] = needs_review
        close_incident = bool(chosen.get("close_incident")) or event_type == "restore"

        unsupported_restore = bool(
            (CONTEXTUAL_CONFIRMED_OUTAGE.search(rm.text or "")
             or ELEVATOR_FUNCTIONAL_DEFECT.search(rm.text or "")
             or re.search(r"\b(?:not|never|hasn['’]?t)\s+(?:been\s+)?(?:fixed|repaired)\b", rm.text or "", re.I))
            and not BACK.search(elevator_restoration_text(rm.text or ""))
            and not FLOOR_SERVICE_NORMAL.search(rm.text or ""))
        if cat == "elevator" and close_incident and unsupported_restore:
            event_type = chosen["event_type"] = "new_issue" if ELEVATOR_FUNCTIONAL_DEFECT.search(rm.text or "") else "status_update"
            close_incident = chosen["close_incident"] = False
            chosen["needs_review"] = needs_review = True

        if cat == "elevator" and close_incident and (
                (PARTIAL_SERVICE.search(rm.text or "") and not asset)
                or (not asset and re.search(r"\b(?:left|right)\s+side\b", rm.text or "", re.I))):
            event_type = chosen["event_type"] = "status_update"
            close_incident = chosen["close_incident"] = False
            chosen["needs_review"] = needs_review = True

        if cat == "elevator" and replacing_closure and not close_incident:
            existing_incident.status = "open"
            existing_incident.end_ts = existing_incident.end_ts_epoch = None

        def same_observed_condition(row: Incident) -> bool:
            if not observations.required() or (chosen.get('observation') or {}).get('review_status') != 'completed':
                return True
            incoming = chosen['observation']
            if incoming['state'] in {'outage','partial_service','malfunction'} and row.asset != incoming['asset']:
                return False
            filed_jobs = session.query(FilingJob).filter(
                FilingJob.incident_id == row.incident_id,
                (FilingJob.attempts > 0) | FilingJob.state.in_(['submitted', 'submission_unknown'])
            ).all()
            filed_source_ids = set()
            for job in filed_jobs:
                try:
                    payload = json.loads(job.payload_json or '{}')
                    preferred = (payload.get('source_evidence') or {}).get('message_id')
                    refs = (payload.get('incident') or {}).get('proof_refs') or ''
                    filed_source_ids.update([preferred] if preferred else [ref.strip() for ref in refs.split(',') if ref.strip()])
                except (ValueError, TypeError, AttributeError):
                    continue
            if filed_jobs and rm.message_id not in filed_source_ids:
                # An aggregate can already contain misassigned later reports.
                # Its most recent observation must not redefine what was filed.
                matching_filed_source = False
                for filed_source_id in filed_source_ids:
                    filed_raw = session.get(RawMessage, filed_source_id)
                    filed_decision = session.get(MessageDecision, filed_source_id)
                    filed = observations.from_decision(filed_decision, filed_raw)
                    if (filed is not None and filed['include']
                            and filed['asset'] == incoming['asset']
                            and observations.condition_kind(filed) == observations.condition_kind(incoming)):
                        matching_filed_source = True
                        break
                if not matching_filed_source:
                    return False
            # Reclassifying this same source preserves its existing identity.
            if existing_decision is not None and existing_decision.incident_id == row.incident_id:
                return True
            prior = session.query(MessageDecision,RawMessage).join(RawMessage,MessageDecision.message_id==RawMessage.message_id).filter(MessageDecision.incident_id==row.incident_id).order_by(RawMessage.ts_epoch.desc()).all()
            for decision, source in prior:
                observed = observations.from_decision(decision,source)
                if observed is not None and observed['include']:
                    if incoming['state'] in {'repair_visit','repair_pending'}:
                        return True
                    return observations.condition_kind(observed) == observations.condition_kind(incoming)
            return False

        if cat == "elevator":
            if close_incident:
                def eligible_for_restore(row: Incident) -> bool:
                    if row.category != "elevator":
                        return False
                    if not same_observed_condition(row):
                        return False
                    if asset != "elevator_both" and row.asset not in {asset, "elevator_both" if asset else None}:
                        return False
                    if asset is None and row.asset is not None:
                        return False
                    if rm.ts_epoch is None or row.last_ts_epoch is None:
                        return True
                    delta = int(rm.ts_epoch) - int(row.last_ts_epoch)
                    return 0 <= delta <= ELEVATOR_CONTINUATION_MAX_SECONDS

                candidates: list[Incident] = []
                if existing_incident and eligible_for_restore(existing_incident):
                    candidates.append(existing_incident)

                query = session.query(Incident).filter(Incident.category == "elevator", Incident.status != "closed")
                if asset and asset != "elevator_both":
                    query = query.filter(
                        (Incident.asset == asset)
                        | (Incident.asset == "elevator_both")
                        | (Incident.asset.is_(None))
                    )
                for row in query.order_by(Incident.last_ts_epoch.desc().nullslast()).all():
                    if eligible_for_restore(row) and all(existing.incident_id != row.incident_id for existing in candidates):
                        candidates.append(row)
                        if asset != "elevator_both":
                            break

                if not candidates:
                    incident = _create_incident(session, cat, asset, rm, title, summary, 2, "closed", max(confidence, 60), True)
                    incident.end_ts = rm.ts_iso
                    incident.end_ts_epoch = rm.ts_epoch
                else:
                    for candidate in candidates:
                        _update_incident(
                            session,
                            candidate,
                            rm,
                            summary,
                            2,
                            confidence,
                            needs_review,
                            title=title,
                            asset=asset,
                            event_type=event_type,
                        )
                        if asset == "elevator_both" or candidate.asset == asset:
                            candidate.status = "closed"
                            candidate.end_ts = rm.ts_iso
                            candidate.end_ts_epoch = rm.ts_epoch
                        else:
                            candidate.status = "open"
                            candidate.end_ts = candidate.end_ts_epoch = None
                            candidate.title = "Elevator service partly restored"
                    incident = candidates[0]
            else:
                query = session.query(Incident).filter(Incident.category == "elevator", Incident.status != "closed")
                if asset and asset != "elevator_both":
                    query = query.filter((Incident.asset == asset) | (Incident.asset == "elevator_both") | (Incident.asset.is_(None)))
                last_open = existing_incident if (existing_incident and existing_incident.category == cat
                                                  and same_observed_condition(existing_incident)) else None
                continuation_event = event_type in {"still_out", "status_update"}
                recent_same_chat_elevator = _has_recent_same_chat_elevator_context(session, rm)
                if last_open is None:
                    for row in query.order_by(Incident.last_ts_epoch.desc().nullslast()).all():
                        if not same_observed_condition(row):
                            continue
                        if rm.ts_epoch is None or row.last_ts_epoch is None:
                            last_open = row
                            break
                        if _can_merge_elevator_follow_up(
                            rm=rm,
                            candidate=row,
                            asset=asset,
                            continuation_event=continuation_event,
                            recent_same_chat_elevator=recent_same_chat_elevator,
                        ):
                            last_open = row
                            break
                        delta = int(rm.ts_epoch) - int(row.last_ts_epoch)
                        if delta > _elevator_merge_window_seconds(asset, continuation_event):
                            break
                if last_open:
                    _update_incident(
                        session,
                        last_open,
                        rm,
                        summary,
                        severity,
                        confidence,
                        needs_review,
                        title=title,
                        asset=asset,
                        event_type=event_type,
                    )
                    incident = last_open
                else:
                    actionable_status_update = bool(
                        event_type == "status_update"
                        and SOURCE_ELEVATOR_AFFECTED_RE.search(f"{rm.text or ''} {title or ''} {summary or ''}")
                    )
                    preserve_status_update = bool(
                        chosen.get("preserve_event_type")
                        or (rules.get("event_type") == "status_update" and ELAPSED_ELEVATOR_EVENT.search(rm.text or ""))
                    )
                    if event_type == "status_update" and actionable_status_update and not preserve_status_update:
                        event_type = "new_issue"
                        chosen["event_type"] = "new_issue"
                    incident = _create_incident(session, cat, asset, rm, title, summary, severity, "open", max(confidence, 80), needs_review)
        else:
            best = existing_incident if existing_incident and existing_incident.category == cat else None
            target_incident_id = str(chosen.get("target_incident_id") or "").strip()
            if best is None and target_incident_id:
                targeted = session.get(Incident, target_incident_id)
                if targeted is not None and targeted.category == cat and targeted.status != "closed":
                    best = targeted
            if best is None:
                rows = session.query(Incident).filter(Incident.category == cat, Incident.status != "closed").order_by(Incident.last_ts_epoch.desc().nullslast()).all()
                for candidate in rows:
                    if asset and candidate.asset and candidate.asset != asset:
                        continue
                    if not _can_merge_non_elevator_incident(candidate, category=cat, title=title, summary=summary):
                        continue
                    if rm.ts_epoch is None or candidate.last_ts_epoch is None:
                        best = candidate
                        break
                    delta = int(rm.ts_epoch) - int(candidate.last_ts_epoch)
                    merge_window_seconds = (
                        ELEVATOR_CONTINUATION_MAX_SECONDS
                        if cat in {"fire_safety", "laundry"} and event_type in {"restore", "still_out", "status_update"}
                        else OTHER_WINDOW_SECONDS
                    )
                    if 0 <= delta <= merge_window_seconds:
                        best = candidate
                        break
                    if delta > merge_window_seconds:
                        break
            if close_incident:
                if best:
                    _update_incident(
                        session,
                        best,
                        rm,
                        summary,
                        severity,
                        confidence,
                        needs_review,
                        title=title,
                        asset=asset,
                        event_type=event_type,
                    )
                    incident = best
                else:
                    incident = _create_incident(
                        session,
                        cat,
                        asset,
                        rm,
                        title,
                        summary,
                        severity,
                        "closed",
                        confidence,
                        needs_review,
                    )
                incident.status = "closed"
                incident.end_ts = rm.ts_iso
                incident.end_ts_epoch = rm.ts_epoch
            elif best:
                _update_incident(
                    session,
                    best,
                    rm,
                    summary,
                    severity,
                    confidence,
                    needs_review,
                    title=title,
                    asset=asset,
                    event_type=event_type,
                )
                incident = best
            else:
                incident = _create_incident(session, cat, asset, rm, title, summary, severity, "open", confidence, needs_review)

    attach_manual_cases_from_text(session, text=rm.text or "", incident=incident, raw_message=rm)
    _record_decision(session, rm, rules, llm_choice, chosen, chosen_source, incident.incident_id if incident else None)
    if incident and allow_filing_job:
        ensure_filing_job_for_incident(session, incident, trigger_message_id=rm.message_id)
    return incident.incident_id if incident else ""
