"""Send only actionable 311 notices to the owner's configured Messages destination."""

from datetime import datetime, timezone
import hashlib
import json
import os
import re
import subprocess
import tempfile
import time
from zoneinfo import ZoneInfo

from sqlalchemy import select

from packages.db import FilingJob, get_session
from packages.nyc311 import handoff, owner_history, push_device, push_notices
from packages.nyc311.planner import OWNER_REVIEW_READY, _payload_sha256
from packages.run_lock import try_file_lock


SEND = """with timeout of 15 seconds
tell application "Messages"
    set routes to every account whose service type is SMS and enabled is true
    if (count of routes) = 0 then set routes to every account whose service type is iMessage and enabled is true
    if (count of routes) = 0 then error "No enabled Messages account"
    set route to item 1 of routes
    set person to participant (system attribute "TENANT_311_NOTICE_TO") of route
    log "TENANT_311_SEND_ENTERED"
    send (system attribute "TENANT_311_NOTICE_TEXT") to person
    return (service type of route) as text
end tell
end timeout"""


def recipient():
    path = handoff.directory() / "recipient.json"
    if not path.exists():
        return None
    if (
        path.is_symlink()
        or path.stat().st_mode & 0o077
        or path.stat().st_uid != os.getuid()
    ):
        raise ValueError("311 alert recipient must be owner-only")
    number = json.loads(path.read_bytes()).get("phone", "")
    if not re.fullmatch(r"\+[1-9]\d{7,14}", number):
        raise ValueError("Invalid 311 alert recipient")
    return number


class TextDeliveryError(RuntimeError):
    def __init__(self, attempted):
        super().__init__(
            "Messages acceptance is unknown"
            if attempted
            else "Messages could not start delivery"
        )
        self.attempted = attempted


def send_message(number, message):
    # No address, recipient, or bearer link in argv, console output, or a shell.
    env = {
        **os.environ,
        "TENANT_311_NOTICE_TO": number,
        "TENANT_311_NOTICE_TEXT": message,
    }
    try:
        result = subprocess.run(
            ["/usr/bin/osascript", "-e", SEND],
            env=env,
            capture_output=True,
            text=True,
            timeout=22,
        )
    except subprocess.TimeoutExpired as exc:
        output = exc.stderr or b""
        if isinstance(output, bytes):
            output = output.decode(errors="replace")
        raise TextDeliveryError("TENANT_311_SEND_ENTERED" in output) from None
    if result.returncode:
        raise TextDeliveryError("TENANT_311_SEND_ENTERED" in result.stderr)
    return result.stdout.strip()


def save(path, data):
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as f:
        json.dump(data, f)
        f.flush()
        os.fsync(f.fileno())
    os.replace(f.name, path)


def waiting(now):
    with get_session() as s:
        rows = s.scalars(
            select(FilingJob).where(
                FilingJob.state.in_(
                    ("awaiting_human_verification", OWNER_REVIEW_READY, owner_history.READY)
                ),
                FilingJob.filing_channel.in_(
                    (
                        "portal_playwright",
                        "portal_playwright_pilot",
                        owner_history.CHANNEL,
                    )
                ),
            )
        ).all()
        result = []
        for job in rows:
            try:
                handoff.actionable(s, job, now)
            except ValueError:
                continue
            result.append(
                (
                    f"{job.job_id}.{_payload_sha256(job)}",
                    handoff.deadline(job),
                    handoff.link(job),
                )
            )
        return result


def dispatch(now=None):
    device = push_device.active()
    number = recipient() if not device else None
    if not device and number is None:
        return {"state": "not_configured", "accepted": 0}
    clock = time.time() if now is None else now
    root = handoff.directory()
    ledger = root / "alerts.json"
    with try_file_lock(root / "alert.lock") as locked:
        if not locked:
            return {"state": "in_progress", "accepted": 0}
        records = json.loads(ledger.read_bytes()) if ledger.exists() else {}
        records = {k: v for k, v in records.items() if v["expires"] > clock - 7 * 86400}
        accepted = 0
        displayed = 0
        opened = 0
        text_fallback = False
        push_errors = 0
        for revision, end, url in waiting(clock):
            stage = "reminder" if end - clock <= 7200 else "initial"
            when = datetime.fromtimestamp(end, ZoneInfo("America/New_York")).strftime(
                "%b %d at %I:%M %p %Z"
            )
            prefix = "Reminder: " if stage == "reminder" else ""
            body = f"{prefix}NYC311 needs your verification. Review the prepared complaint by {when}."
            if device:
                identity = revision + "." + stage
                previous = push_notices.state(device, identity)
                result = push_notices.issue(
                    device, identity, url=url, body=body, expires=end, now=clock
                )
                receipt = push_notices.state(device, identity)
                accepted += int(
                    result == "accepted" and not previous.get("accepted_at")
                )
                displayed += int(bool(receipt.get("shown")))
                opened += int(bool(receipt.get("opened")))
                push_errors += int(result not in ("accepted", "sending"))
                if result != "subscription_expired":
                    continue
                number = recipient()
                if not number:
                    continue
                text_fallback = True
            key = hashlib.sha256((number + revision).encode()).hexdigest()
            record = records.setdefault(key, {"expires": end})
            delivery = record.get(stage, {})
            if delivery.get("accepted") or clock < delivery.get("retry_after", 0):
                continue
            message = f"{body} {url}"
            # Back off even if the OS accepts a message then the process loses its reply.
            record[stage] = {"retry_after": clock + 900, "accepted": False}
            save(ledger, records)
            try:
                route = send_message(number, message)
            except TextDeliveryError as exc:
                record[stage]["error"] = (
                    "acceptance_unconfirmed"
                    if exc.attempted
                    else "transport_unavailable"
                )
                if exc.attempted:
                    record[stage]["retry_after"] = end
            except (OSError, RuntimeError, subprocess.SubprocessError):
                record[stage]["error"] = "transport_unavailable"
            else:
                record[stage].update(accepted=True, transport=route, accepted_at=clock)
                accepted += 1
            save(ledger, records)
        return {
            "state": "checked",
            "accepted": accepted,
            "transport": "web_push" if device else "Messages",
            "displayed": displayed,
            "opened": opened,
            "messages_fallback": text_fallback,
            "delivery_errors": push_errors
            + sum(
                any(r.get(k, {}).get("error") for k in ("initial", "reminder"))
                for r in records.values()
                if r["expires"] > clock
            ),
        }
