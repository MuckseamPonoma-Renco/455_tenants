"""Preserve separate residents who use the same words in one export."""
from collections import defaultdict
import json

from packages.tasker_capture import cross_source_duplicate_window_seconds, cross_source_text_signature, normalize_tasker_capture
from packages.timeutil import parse_ts_to_epoch
from packages.whatsapp.attachments import parse_attachment_manifest
from packages.whatsapp.edited_alias import comma_spacing


def competing_witness_ids(identities):
    # Two timestamps up to twice the alias window apart can match one live row.
    window = 2 * cross_source_duplicate_window_seconds()
    groups = defaultdict(list)
    for identity in identities:
        msg = identity.message
        epoch = parse_ts_to_epoch(msg.ts_iso)
        if epoch is None:
            continue
        normalized = normalize_tasker_capture(msg.chat_name, msg.sender, msg.text)
        groups[(normalized.chat_name, comma_spacing(cross_source_text_signature(msg.text)))].append(
            (epoch, normalized.sender.casefold(), identity.message_id)
        )
    result = set()
    for group in groups.values():
        group.sort()
        # Nearest earlier and later observations by a different resident are
        # sufficient, including a long run of repeated messages by one person.
        for scan in (group, reversed(group)):
            previous_witness = previous_epoch = other_epoch = None
            for epoch, witness, identifier in scan:
                if witness != previous_witness:
                    other_epoch = previous_epoch
                if other_epoch is not None and abs(epoch - other_epoch) <= window:
                    result.add(identifier)
                previous_witness, previous_epoch = witness, epoch
    return result


def preserve_distinct_witness(attachments):
    # Persist the ambiguity when a distinct archive source is first inserted.
    # A later standalone live intake or reconciliation has no full export in hand.
    manifest = parse_attachment_manifest(attachments)
    manifest.setdefault("message_context", {})["distinct_export_witness"] = True
    return json.dumps(manifest, ensure_ascii=False, sort_keys=True)
