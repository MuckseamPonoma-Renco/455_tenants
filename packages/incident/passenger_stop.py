"""Recognize a completed sequence in a passenger's own account of a stopped car."""

import re


# Match the entire account. A new failure, unanswered question, hypothetical
# or negated restart must go through the ordinary contextual review.
_ACCOUNT = re.compile(
    r"\s*(?:(?:i|we)\s+)?(?:just\s+)?(?:got|was|were)\s+(?:briefly\s+)?(?:stuck|trapped)\s+"
    r"in(?:side)?\s+(?:the|an?|our)\s+(?:(?P<side>north|south)\s+)?(?:elevator|lift)"
    r"(?:\s+for\s+(?P<duration>(?:some|several|a few|\d+)\s+(?:mins?|minutes?|seconds?)))?"
    r"[\s.,!():-]*"
    r"(?:(?:and\s+)?(?:(?:i|we)\s+)?(?:had to\s+)?(?:use[d]?|press(?:ed)?|push(?:ed)?|hit)\s+"
    r"(?:the\s+)?(?P<button>(?:call|emergency|help)(?:\s+call)?\s+button)[\s.,!]*)?"
    r"(?:(?:and|then|eventually|finally|but)\s+)*(?:it|the\s+(?:car|lift|elevator))\s+"
    r"(?:(?:eventually|finally)\s+)?(?:started\s+moving\s+again|began\s+moving\s+again|"
    r"moved\s+again|resumed\s+moving)[.!\s]*",
    re.I,
)


def passenger_stop_observation(text: str) -> dict | None:
    match = _ACCOUNT.fullmatch(text)
    if not match:
        return None
    side = (match["side"] or "").lower()
    car = f"the {side.title()} elevator" if side else "an elevator"
    duration = re.sub(r"\bmins?\b", "minutes", (match["duration"] or "").lower())
    first = f"A passenger reported getting stuck in {car}"
    if duration:
        first += f" for {duration}"
    if match["button"]:
        first += f" and using the {match['button'].lower()}"
    return dict(
        include=True,
        category="elevator",
        asset=f"elevator_{side}" if side else None,
        state="condition",
        time_scope="past",
        certainty="stated",
        source_quote=text.strip(),
        public_summary=first + ". The car subsequently moved again.",
        needs_review=False,
        context_message_ids=[],
    )
