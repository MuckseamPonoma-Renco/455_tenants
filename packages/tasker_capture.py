from __future__ import annotations

import os
import re
import unicodedata
from dataclasses import dataclass

from packages.audit import sender_hash
from packages.db import RawMessage
from packages.whatsapp.attachments import parse_attachment_manifest

PLACEHOLDER_RE = re.compile(r"^%[A-Za-z0-9_]+$")
CHAT_SENDER_RE = re.compile(r"^(?P<chat>.+?)(?: \((?:\d+) messages?\))?(?:: (?P<sender>.+))?$")
TEXT_SENDER_RE = re.compile(r"^(?:~\s*)?(?P<sender>[^:]{1,120}): (?P<text>.+)$")
NEW_MESSAGES_RE = re.compile(r"^\d+\s+new messages?$", re.IGNORECASE)
LIVE_CAPTURE_SOURCES = ("tasker", "whatsapp_web")
CROSS_SOURCE_DUPLICATE_SOURCES = ("zip_import", "export")
CROSS_SOURCE_SHORT_OPERATIONAL_RE = re.compile(
    r"\b(?:north|south|both|elevators?|lifts?|still\s+out|out|down|working|moving|in\s+service|"
    r"fire\s*hoses?|firehouses?|washers?|dryers?|same\s+going\s+(?:up|down))\b",
    re.IGNORECASE,
)


def _clean(value: str | None) -> str:
    return (value or "").replace("\u202f", " ").replace("\u200e", "").replace("\u200f", "").strip()


def _is_placeholder(value: str | None) -> bool:
    return bool(PLACEHOLDER_RE.fullmatch(_clean(value)))


def _clean_sender(value: str | None) -> str:
    sender = _clean(value)
    while sender.startswith("~"):
        sender = sender[1:].strip()
    return sender


@dataclass(frozen=True)
class NormalizedTaskerCapture:
    chat_name: str
    sender: str
    text: str

    @property
    def sender_hash(self) -> str:
        return sender_hash(self.sender)

    @property
    def signature(self) -> tuple[str, str, str]:
        return (self.chat_name, self.sender, self.text)

    @property
    def sender_text_signature(self) -> tuple[str, str]:
        return (self.sender, self.text)


def tasker_duplicate_window_seconds() -> int:
    raw = (os.environ.get("TASKER_DUPLICATE_WINDOW_SECONDS") or "").strip()
    try:
        return max(0, int(raw))
    except Exception:
        return 24 * 60 * 60


def cross_source_duplicate_window_seconds() -> int:
    raw = (os.environ.get("CROSS_SOURCE_DUPLICATE_WINDOW_SECONDS") or "").strip()
    try:
        return max(0, int(raw))
    except Exception:
        return 120


def cross_source_duplicate_min_text_chars() -> int:
    raw = (os.environ.get("CROSS_SOURCE_DUPLICATE_MIN_TEXT_CHARS") or "").strip()
    try:
        return max(1, int(raw))
    except Exception:
        # Archive and live capture use different sender/chat labels, so an
        # exact text match close in time is the identity signal. Keep a small
        # floor to avoid collapsing routine replies such as "yes" or "thanks".
        return 16


def normalize_tasker_capture(chat_name: str | None, sender: str | None, text: str | None) -> NormalizedTaskerCapture:
    raw_chat = _clean(chat_name)
    raw_sender = _clean(sender)
    raw_text = _clean(text)

    chat = "" if _is_placeholder(raw_chat) else raw_chat
    resolved_sender = "" if _is_placeholder(raw_sender) else _clean_sender(raw_sender)
    resolved_text = "" if _is_placeholder(raw_text) else raw_text

    parsed_sender = ""
    if chat:
        match = CHAT_SENDER_RE.match(chat)
        if match:
            chat = _clean(match.group("chat"))
            parsed_sender = _clean_sender(match.group("sender"))

    if not resolved_sender and parsed_sender:
        resolved_sender = parsed_sender

    if not resolved_sender and resolved_text:
        match = TEXT_SENDER_RE.match(resolved_text)
        if match:
            resolved_sender = _clean_sender(match.group("sender"))
            resolved_text = _clean(match.group("text"))

    return NormalizedTaskerCapture(
        chat_name=chat,
        sender=resolved_sender,
        text=resolved_text,
    )


def is_noise_tasker_capture(chat_name: str | None, sender: str | None, text: str | None) -> bool:
    normalized = normalize_tasker_capture(chat_name, sender, text)
    if not normalized.text:
        return True
    return bool(NEW_MESSAGES_RE.fullmatch(normalized.text))


def _recent_duplicate_candidates(
    session,
    *,
    ts_epoch: int,
    sources: tuple[str, ...] | None,
    window_seconds: int | None = None,
) -> list[RawMessage]:
    window = tasker_duplicate_window_seconds() if window_seconds is None else max(0, int(window_seconds))
    candidates = (
        session.query(RawMessage)
        .filter(
            RawMessage.ts_epoch.is_not(None),
            RawMessage.ts_epoch >= int(ts_epoch) - window,
            RawMessage.ts_epoch <= int(ts_epoch) + window,
        )
    )
    if sources:
        candidates = candidates.filter(RawMessage.source.in_(sources))
    return candidates.all()


def cross_source_text_signature(text: str | None, *, normalize_export_annotations: bool = True) -> str:
    clean = _clean(text).translate(str.maketrans({"’": "'", "‘": "'", "“": '"', "”": '"'}))
    # Export UI annotations are not part of a caption or an edited message.
    # Never erase the underlying edited wording or a media-only placeholder.
    if normalize_export_annotations:
        clean = re.sub(r"\s*<This message was edited>\s*$", "", clean, flags=re.I)
        clean = re.sub(r"(?<=\S)\s+(?:image|video|audio|sticker|document) omitted\s*$", "", clean, flags=re.I)
    # Live capture can omit a trailing reaction emoji that the exported archive
    # preserves. Ignore pictographic symbols for cross-source identity while
    # retaining ordinary punctuation and text.
    clean = "".join(
        " " if unicodedata.category(char) in {"So", "Sk"} or char in {"\ufe0f", "\u200d"} else char
        for char in clean
    )
    return re.sub(r"\s+", " ", clean).strip().casefold()


def is_cross_source_duplicate_candidate(text: str | None) -> bool:
    """Keep generic short replies distinct while admitting operational updates."""
    target = cross_source_text_signature(text)
    return bool(target) and (
        len(target) >= cross_source_duplicate_min_text_chars()
        or bool(CROSS_SOURCE_SHORT_OPERATIONAL_RE.search(target))
    )


def witnessed_archive(row: RawMessage) -> bool:
    context = parse_attachment_manifest(row.attachments).get("message_context") or {}
    return context.get("distinct_export_witness") is True


def same_witness(left: str | None, right: str | None) -> bool:
    witness = _clean_sender(left).casefold()
    return bool(witness) and witness == _clean_sender(right).casefold()


def find_recent_cross_source_duplicate(
    session,
    *,
    text: str | None,
    ts_epoch: int | None,
    sources: tuple[str, ...],
    sender: str | None = None,
    chat_name: str | None = None,
    require_same_witness: bool = False,
) -> RawMessage | None:
    if ts_epoch is None:
        return None
    target = cross_source_text_signature(text)
    if not is_cross_source_duplicate_candidate(text):
        return None
    window = cross_source_duplicate_window_seconds()
    if window <= 0:
        return None
    candidates = _recent_duplicate_candidates(
        session,
        ts_epoch=int(ts_epoch),
        sources=sources,
        window_seconds=window,
    )
    for row in sorted(candidates, key=lambda item: abs(int(item.ts_epoch or 0) - int(ts_epoch))):
        if (require_same_witness or witnessed_archive(row)) and not same_witness(sender, row.sender):
            continue
        if cross_source_text_signature(row.text) == target:
            return row
    from packages.whatsapp.edited_alias import edited_match
    return edited_match(session, candidates, text, sender, chat_name, ts_epoch, require_same_witness)


def find_recent_duplicate(
    session,
    *,
    chat_name: str | None,
    sender: str | None,
    text: str | None,
    ts_epoch: int | None,
    sources: tuple[str, ...] | None = None,
    require_chat_match: bool = True,
) -> RawMessage | None:
    if ts_epoch is None:
        return None

    target = normalize_tasker_capture(chat_name, sender, text)
    if not target.text:
        return None

    window = tasker_duplicate_window_seconds()
    if window <= 0:
        return None

    candidates = _recent_duplicate_candidates(session, ts_epoch=int(ts_epoch), sources=sources)
    fallback: RawMessage | None = None
    for row in sorted(candidates, key=lambda item: abs(int(item.ts_epoch or 0) - int(ts_epoch))):
        normalized = normalize_tasker_capture(row.chat_name, row.sender, row.text)
        if normalized.sender_text_signature != target.sender_text_signature:
            continue
        if normalized.chat_name == target.chat_name:
            return row
        if require_chat_match:
            if not normalized.chat_name or not target.chat_name:
                return row
            continue
        if fallback is None:
            fallback = row
    return fallback


def find_recent_tasker_duplicate(
    session,
    *,
    chat_name: str | None,
    sender: str | None,
    text: str | None,
    ts_epoch: int | None,
) -> RawMessage | None:
    return find_recent_duplicate(
        session,
        chat_name=chat_name,
        sender=sender,
        text=text,
        ts_epoch=ts_epoch,
        sources=("tasker",),
        require_chat_match=True,
    )


def find_recent_live_capture_duplicate(
    session,
    *,
    chat_name: str | None,
    sender: str | None,
    text: str | None,
    ts_epoch: int | None,
) -> RawMessage | None:
    return find_recent_duplicate(
        session,
        chat_name=chat_name,
        sender=sender,
        text=text,
        ts_epoch=ts_epoch,
        sources=LIVE_CAPTURE_SOURCES,
        require_chat_match=True,
    )
