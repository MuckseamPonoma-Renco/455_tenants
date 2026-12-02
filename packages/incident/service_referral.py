"""Recognize an answer about a previous service referral, rather than a new visit."""

import re


def prior_referral_question(text, context):
    # An affirmative answer with a past arrangement and only "it" as its
    # object cannot establish a new visit. Require the actual prior question.
    if not re.fullmatch(
        r"\s*(?:yes|yeah|yep)[!.,\s]+(?:and\s+)?(?:they|we|the (?:super|manager))\s+"
        r"arranged\s+(?:to\s+(?:get|have)|for)\s+(?:[\w'’-]+\s+){0,4}"
        r"(?:electrician|plumber|technician|mechanic)\s+to\s+(?:fix|repair|check)\s+it[.!\s]*",
        text,
        re.I,
    ):
        return None
    target = next(
        (
            r["target_metadata"].get("epoch")
            for r in context
            if r.get("target_metadata")
        ),
        None,
    )
    if not isinstance(target, int):
        return None
    parents = [r for r in context if r.get("quoted_reply_parent")]
    recent = [
        r
        for r in (parents or context)
        if r.get("message_id")
        and r.get("source_sha256")
        and isinstance(r.get("ts_epoch"), int)
        and 0 <= target - r["ts_epoch"] <= 300
    ]
    # Avoid assigning a reply to the wrong question at a conversation change.
    latest = max((r["ts_epoch"] for r in recent), default=None)
    nearest = {r["message_id"]: r for r in recent if r["ts_epoch"] == latest}
    if len(nearest) == 1:
        row = next(iter(nearest.values()))
        if re.search(
            r"\b(?:has anyone|have (?:any of you|you)) ever\b[^?]*\?",
            row.get("text", ""),
            re.I,
        ):
            return row
    return None
