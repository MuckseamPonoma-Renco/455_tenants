"""Whole statements where a count or a button's grammatical role changes the reported fault."""
import re


_ONE_CAR = re.compile(
    r"\s*(?:(not sure if (?:it(?:'s|’s| is) )?being worked on)[,\s]+but\s+)?"
    r"(?:currently\s+|now\s+)?back to\s+(?:only\s+)?(?:one|1\ufe0f?\u20e3?)\s+"
    r"(?:working\s+)?(?:elevator(?:/lift)?|lift)[.!\s]*", re.I,
)
_WORKAROUND = re.compile(
    r"\s*I\s+(?:press|push)\s+(?:the\s+)?(\d{1,2}(?:st|nd|rd|th))\s+"
    r"(?:floor|flr)(?:\s+button)?\s+when\s+(?:the\s+)?(?:L|lobby)(?:\s+button)?\s+"
    r"(?:doesn['’]t|does not)\s+move\s+the\s+(?:elevator|car)[.!\s]*", re.I,
)


_BASEMENT = re.compile(
    r"\s*(?:the\s+)?(north|south)\s+(?:lift|elevator)\s+has been a no[- ]go to "
    r"(?:the )?basement for (?:many[,\s]+)*weeks[.!\s]*", re.I,
)


def control_observation(text):
    one = _ONE_CAR.fullmatch(text)
    alternate = _WORKAROUND.fullmatch(text)
    basement = _BASEMENT.fullmatch(text)
    if not one and not alternate and not basement:
        return None
    asset = None
    if one:
        state, timing = "partial_service", "current"
        summary = "Tenant reports only one elevator operating."
        if one.group(1):
            summary += " Whether repairs are underway is unknown."
    elif basement:
        side = basement.group(1).lower()
        asset = "elevator_" + side
        state, timing = "malfunction", "current"
        summary = f"Tenant reports the {side} elevator has not served the basement for weeks."
    else:
        state, timing = "malfunction", "uncertain"
        summary = f"Tenant presses the {alternate.group(1).lower()} floor button when the lobby button does not move the car."
    return dict(include=True, category="elevator", asset=asset, state=state, time_scope=timing,
                certainty="stated", source_quote=text.strip(), public_summary=summary,
                needs_review=False, context_message_ids=[])
