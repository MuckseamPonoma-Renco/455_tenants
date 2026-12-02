"""Track push-provider acceptance separately from a phone displaying or opening a notice."""

import hashlib
import hmac
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import time
from urllib.parse import urlsplit

from packages.nyc311 import push_device as devices

ROOT = Path(__file__).resolve().parents[2]


def _topic(device, identity):
    return hashlib.sha256(
        (device["browser"]["credential"] + identity).encode()
    ).hexdigest()[:32]


def deliver(data):
    # The staged Mac can use an isolated copy of the dependency without changing the worker's environment.
    env = os.environ.copy()
    vendor = ROOT / ".311-push-deps"
    if vendor.is_dir():
        env["PYTHONPATH"] = str(vendor)
    try:
        proc = subprocess.run(
            [sys.executable, "-m", "packages.nyc311.push_sender"],
            cwd=ROOT,
            env=env,
            input=json.dumps(data),
            capture_output=True,
            text=True,
            timeout=16,
        )
    except subprocess.TimeoutExpired:
        return "acceptance_unknown"
    outcome = proc.stdout.strip()
    return (
        outcome
        if proc.returncode == 0
        and outcome
        in {
            "accepted",
            "subscription_expired",
            "rejected",
            "unavailable",
            "acceptance_unknown",
        }
        else "unavailable"
    )


def issue(device, identity, *, url, body, expires, test=False, now=None):
    clock = time.time() if now is None else now
    browser = device["browser"]
    topic = _topic(device, identity)
    if expires <= clock:
        return "expired"
    with devices.edit("push-notices") as records:
        for key in list(records):
            if records[key]["expires"] < clock - 7 * 86400:
                del records[key]
        previous = records.get(topic, {})
        if test and previous.get("expires", 0) <= clock:
            previous = {}
        if previous.get("shown") or previous.get("result") == "accepted":
            return previous.get("result", "accepted")
        if previous.get("retry_after", 0) > clock:
            return previous.get("result", "sending")
        # Reuse the acknowledgement on retries, so a delayed receipt can close the first attempt.
        token = previous.get("token") or secrets.token_urlsafe(30)
        records[topic] = {
            "expires": expires,
            "token": token,
            "retry_after": clock + 120,
            "result": "sending",
        }
    origin = urlsplit(os.environ["PUBLIC_BASE_URL"])
    if (
        origin.scheme != "https"
        or not origin.hostname
        or origin.username
        or origin.password
    ):
        raise ValueError("Invalid public origin for 311 notifications")
    data = {
        "subscription": browser["subscription"],
        "private_key": device["private_key"],
        "contact": f"https://{origin.netloc}",
        "topic": topic,
        "ttl": min(86400, max(1, int(expires - clock))),
        "message": {
            "body": body,
            "url": url,
            "topic": topic,
            "token": token,
            "test": test,
            "safari": bool(browser.get("safari_checked_at")) and not test,
        },
    }
    if test and browser.get("safari_checked_at"):
        data["message"]["setup"] = devices.safari_setup(device, via_alert=True)["url"]
    result = deliver(data)
    with devices.edit("push-notices") as records:
        record = records[topic]
        record.update(
            result=result,
            retry_after=expires if result == "subscription_expired" else clock + 900,
        )
        if result == "accepted":
            record["accepted_at"] = clock
    return result


def acknowledge(topic, token, kind):
    with devices.edit("push-notices") as records:
        record = records.get(topic, {})
        if (
            kind not in {"shown", "opened"}
            or not record
            or time.time() > record["expires"] + 86400
            or not hmac.compare_digest(token, record["token"])
        ):
            raise PermissionError("Invalid notification receipt")
        record.setdefault(kind, time.time())


def test_status(device):
    identity = (
        "safari-handoff-test"
        if device["browser"].get("safari_checked_at")
        else "device-test"
    )
    topic = _topic(device, identity)
    record = devices.read(devices.directory() / "push-notices.json").get(topic, {})
    return {
        "transport": record.get("result"),
        "shown": bool(record.get("shown")),
        "opened": bool(record.get("opened")),
    }


def state(device, identity):
    topic = _topic(device, identity)
    return devices.read(devices.directory() / "push-notices.json").get(topic, {})
