"""Resolve an acoustic reply to a recent, evidenced elevator-service question."""
import re


_CAR = r"(?:(?:the|either|both)\s+)?(?:(?:north|south)\s+)?(?:elevators?|lifts?)"
_STATUS = r"(?:working|running|operating|in service|down|out)"
_INTERVAL = r"(?:\s+in the (?:last|past) (?:\d{1,2}|five|ten|fifteen|twenty|thirty) minutes?)?"
_SERVICE_QUESTION = re.compile(
    rf"(?:(?:is|are|was|were)\s+{_CAR}\s+{_STATUS}{_INTERVAL}|"
    rf"has anyone seen\s+{_CAR}{_INTERVAL}\s+{_STATUS}{_INTERVAL})[?!\s]*", re.I
)


def acoustic_context(text: str, context_rows: list[dict]) -> dict | None:
    if not re.fullmatch(r"\s*I\s+hear\s+(?:one|it)\s+moving[.!\s]*", text, re.I):
        return None
    target = next((r["target_metadata"] for r in context_rows if r.get("target_metadata")), {})
    target_epoch = target.get("epoch")
    if not isinstance(target_epoch, int):
        return None
    parents = {r.get("message_id"): r for r in context_rows if r.get("quoted_reply_parent")}
    if parents:
        if len(parents) != 1 or None in parents:
            return None
        # A quoted reply is attached to that parent even if a newer unrelated
        # conversation is visible. A stale or indirect parent requires review.
        context_rows = list(parents.values())

    recent = sorted(
        (r for r in context_rows if r.get("message_id") and r.get("source_sha256")
         and isinstance(r.get("ts_epoch"), int) and 0 < target_epoch - r["ts_epoch"] <= 600),
        key=lambda row: row["ts_epoch"], reverse=True,
    )
    followup_question = re.compile(
        r"(?:is|was)\s+(?:one|either)\s+(?:working|running)(?:\s+at\s+least)?[?!\s]*", re.I
    )
    for position, row in enumerate(recent):
        body = row.get("text", "").strip()
        if row.get("decision_category") not in {None, "", "other", "elevator"} or re.search(
            r"\b(?:trucks?|trains?|buses|bus|vans?|vehicles?|escalators?|washers?|dryers?|"
            r"washing machines?|moving cars?|garbage compactors?)\b", body, re.I
        ):
            return None
        if _SERVICE_QUESTION.fullmatch(body):
            return row
        # A mixed remark mentioning a lift cannot establish what moved.
        if re.search(r"\b(?:elevators?|lifts?)\b", body, re.I):
            return None
        if (position == 0 or "?" in body) and not followup_question.fullmatch(body):
            return None
    return None
