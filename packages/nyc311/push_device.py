"""Pair a single owner's browser and keep its subscription and receipts on the Mac."""

import base64
from contextlib import contextmanager
import fcntl
import hashlib
import hmac
import json
import os
import re
import secrets
import tempfile
import time
from urllib.parse import urlsplit

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec

from packages.nyc311.handoff import directory


def digest(value):
    return hashlib.sha256(value.encode()).hexdigest()


def encode(raw):
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode()


def _decode(value, size):
    if not isinstance(value, str) or not re.fullmatch(r"[\w-]+", value, re.ASCII):
        raise ValueError("Invalid subscription key")
    raw = base64.urlsafe_b64decode(value + "=" * (-len(value) % 4))
    if len(raw) != size:
        raise ValueError("Invalid subscription key length")
    return raw


def validate_subscription(value):
    endpoint = value.get("endpoint", "")
    url = urlsplit(endpoint)
    host = url.hostname or ""
    trusted = (
        host
        in {
            "web.push.apple.com",
            "push.apple.com",
            "fcm.googleapis.com",
            "updates.push.services.mozilla.com",
        }
        or host.endswith(".push.apple.com")
        or host.endswith(".push.services.mozilla.com")
        or host.endswith(".notify.windows.com")
    )
    if (
        url.scheme != "https"
        or not trusted
        or url.username
        or url.password
        or url.port not in (None, 443)
        or url.fragment
        or len(endpoint) > 2048
        or len(url.path) < 2
    ):
        raise ValueError("Unsupported push-service endpoint")
    keys = value.get("keys") or {}
    point = _decode(keys.get("p256dh"), 65)
    ec.EllipticCurvePublicKey.from_encoded_point(ec.SECP256R1(), point)
    _decode(keys.get("auth"), 16)
    return {
        "endpoint": endpoint,
        "keys": {"p256dh": keys["p256dh"], "auth": keys["auth"]},
    }


def private_root():
    root = directory()
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    if (
        root.is_symlink()
        or root.stat().st_uid != os.getuid()
        or root.stat().st_mode & 0o077
    ):
        raise ValueError("311 device storage must be owner-only")
    return root


def read(path):
    if not path.exists():
        return {}
    if (
        path.is_symlink()
        or path.stat().st_uid != os.getuid()
        or path.stat().st_mode & 0o077
    ):
        raise ValueError("311 device file must be owner-only")
    return json.loads(path.read_bytes())


def write(path, value):
    with tempfile.NamedTemporaryFile("w", dir=path.parent, delete=False) as f:
        json.dump(value, f)
        f.flush()
        os.fsync(f.fileno())
    os.replace(f.name, path)


@contextmanager
def edit(name):
    root = private_root()
    path = root / (name + ".json")
    with (root / (name + ".lock")).open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        data = read(path)
        yield data
        write(path, data)


def start_pairing():
    code = secrets.token_urlsafe(18)
    with edit("device") as data:
        if "private_key" not in data:
            key = ec.generate_private_key(ec.SECP256R1())
            data["private_key"] = encode(
                key.private_bytes(
                    serialization.Encoding.DER,
                    serialization.PrivateFormat.PKCS8,
                    serialization.NoEncryption(),
                )
            )
            data["public_key"] = encode(
                key.public_key().public_bytes(
                    serialization.Encoding.X962,
                    serialization.PublicFormat.UncompressedPoint,
                )
            )
        data["pairing"] = {"digest": digest(code), "expires": time.time() + 12 * 3600}
    return code


def _check_code(data, code):
    pairing = data.get("pairing", {})
    if pairing.get("expires", 0) <= time.time() or not hmac.compare_digest(
        pairing["digest"], digest(code)
    ):
        raise PermissionError("The 311 pairing code is invalid or expired")


def public_key(code):
    data = read(directory() / "device.json")
    _check_code(data, code)
    return data["public_key"]


def enroll(code, subscription):
    with edit("device") as data:
        _check_code(data, code)
        sub = validate_subscription(subscription)
        secret = secrets.token_urlsafe(28)
        data["browser"] = {"subscription": sub, "credential": digest(secret)}
        del data["pairing"]
    return secret


def active():
    data = read(directory() / "device.json")
    if data.get("browser", {}).get("subscription"):
        return data
    return None


def authorize_device(secret):
    device = active()
    if not device or not hmac.compare_digest(
        device["browser"]["credential"], digest(secret)
    ):
        raise PermissionError("This phone must be paired again")
    return device
