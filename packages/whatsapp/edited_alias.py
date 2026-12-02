"""Identity evidence for an edited archive caption whose comma spacing changed on the web."""

import re

from sqlalchemy import func, select
from sqlalchemy.orm import aliased

from packages.audit import sender_hash
from packages.db import RawMessage


def comma_spacing(text: str) -> str:
    # Keep numeric separators, words, punctuation and their order intact.
    return re.sub(r"(?<=[^\W\d_]) +,(?= [^\W\d_])", ",", text)


def edited_equivalent(left, right):
    from packages.tasker_capture import cross_source_text_signature

    if not any(
        (t or "").rstrip().casefold().endswith("<this message was edited>")
        for t in (left, right)
    ):
        return False
    a, b = (cross_source_text_signature(t) for t in (left, right))
    return a != b and comma_spacing(a) == comma_spacing(b)


def corroborated_labels(session, archive_sender, live_sender, rooms, minute):
    """Cross-label matches need independent retained texts from two other minutes."""
    from packages.tasker_capture import (
        CROSS_SOURCE_DUPLICATE_SOURCES,
        LIVE_CAPTURE_SOURCES,
    )

    if not archive_sender or not live_sender:
        return False
    archive, live = aliased(RawMessage), aliased(RawMessage)
    live_hash, archive_hash = sender_hash(live_sender), sender_hash(archive_sender)
    query = (
        select(archive.sender_hash, live.sender_hash, archive.text, live.ts_epoch)
        .join_from(
            archive,
            live,
            (archive.text == live.text)
            & (live.ts_epoch == archive.ts_epoch - (archive.ts_epoch % 60)),
        )
        .where(
            archive.source.in_(CROSS_SOURCE_DUPLICATE_SOURCES),
            live.source.in_(LIVE_CAPTURE_SOURCES),
            archive.chat_name.in_(rooms),
            live.chat_name.in_(rooms),
            live.ts_epoch != minute,
            func.length(archive.text) >= 32,
            (archive.sender_hash == archive_hash) | (live.sender_hash == live_hash),
        )
    )
    texts, times = set(), set()
    for archived, captured, body, stamp in session.execute(query):
        if archived != archive_hash or captured != live_hash:
            return False
        texts.add(body)
        times.add(stamp)
    return len(texts) >= 2 and len(times) >= 2


def edited_match(session, candidates, body, sender, chat, epoch, strict):
    from packages.incident.source_observation import chat_aliases
    from packages.tasker_capture import (
        CROSS_SOURCE_DUPLICATE_SOURCES,
        same_witness,
        witnessed_archive,
    )

    rooms = chat_aliases(chat)
    matches = [
        r
        for r in candidates
        if r.chat_name in rooms
        and r.ts_epoch // 60 == epoch // 60
        and edited_equivalent(r.text, body)
    ]
    if len(matches) != 1:
        return None
    row = matches[0]
    if same_witness(sender, row.sender):
        return row
    if strict or witnessed_archive(row):
        return None
    archive_sender, live_sender = (
        (row.sender, sender)
        if row.source in CROSS_SOURCE_DUPLICATE_SOURCES
        else (sender, row.sender)
    )
    return (
        row
        if corroborated_labels(
            session, archive_sender, live_sender, rooms, epoch - epoch % 60
        )
        else None
    )
