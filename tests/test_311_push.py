import json
import time
from unittest.mock import Mock

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec
import http_ece
import pytest
import requests

from packages.nyc311 import handoff_alerts, push_device, push_notices, push_sender


@pytest.fixture
def subscription():
    key = ec.generate_private_key(ec.SECP256R1())
    public = key.public_key().public_bytes(
        serialization.Encoding.X962, serialization.PublicFormat.UncompressedPoint
    )
    return key, {
        "endpoint": "https://web.push.apple.com/fixture-device",
        "keys": {
            "auth": push_device.encode(b"a" * 16),
            "p256dh": push_device.encode(public),
        },
    }


def auth(token):
    return {"Authorization": "Bearer " + token}


def test_pairing_push_encryption_and_phone_acknowledgement(
    client, monkeypatch, subscription
):
    monkeypatch.setenv("PUBLIC_BASE_URL", "https://fixture.invalid")
    key, sub = subscription
    code = push_device.start_pairing()
    api = "/operator/311-push/"
    assert client.get(api + "key").status_code == 403
    assert client.get(api + "key", headers=auth(code)).json()["key"]
    assert (
        client.post(
            api + "enroll",
            json=dict(sub, endpoint="https://localhost/target"),
            headers=auth(code),
        ).status_code
        == 400
    )
    device = client.post(api + "enroll", json=sub, headers=auth(code)).json()["device"]
    assert client.post(api + "enroll", json=sub, headers=auth(code)).status_code == 403
    assert "private_key" not in client.get(api + "status", headers=auth(device)).text
    captured = []

    def intercepted(data):
        session = Mock()
        session.post.return_value.status_code = 201
        assert push_sender.send(data, session=session) == "accepted"
        (url,) = session.post.call_args.args
        assert url == sub["endpoint"]
        args = session.post.call_args.kwargs
        ciphertext = args["data"]
        assert b"311 alert test" not in ciphertext
        assert (
            "vapid "
            in requests.structures.CaseInsensitiveDict(args["headers"])[
                "Authorization"
            ].lower()
        )
        message = json.loads(
            http_ece.decrypt(
                ciphertext, private_key=key, auth_secret=b"a" * 16, version="aes128gcm"
            )
        )
        captured.append(message)
        return "accepted"

    monkeypatch.setattr(push_notices, "deliver", intercepted)
    assert client.post(api + "test", headers=auth(device)).json() == {
        "transport": "accepted",
        "shown": False,
        "opened": False,
    }
    assert (
        client.post(api + "test", headers=auth(device)).json()["transport"]
        == "accepted"
        and len(captured) == 1
    )
    msg = captured[0]
    assert msg["url"] == "/operator/311"
    ack = {"topic": msg["topic"], "token": msg["token"], "kind": "shown"}
    assert client.post(api + "ack", json=dict(ack, token="a" * 40)).status_code == 403
    assert client.post(api + "ack", json=ack).status_code == 200
    assert client.get(api + "status", headers=auth(device)).json() == {
        "transport": "accepted",
        "shown": True,
        "opened": False,
    }
    assert client.post(api + "ack", json=dict(ack, kind="opened")).status_code == 200
    assert client.get(api + "status", headers=auth(device)).json()["opened"]
    assert not (push_device.directory() / "device.json").stat().st_mode & 0o077
    second = push_device.start_pairing()
    push_device.enroll(second, sub)
    assert client.get(api + "status", headers=auth(device)).status_code == 403


def test_real_hold_dispatch_uses_push_once_and_reports_display(
    monkeypatch, subscription
):
    monkeypatch.setenv("PUBLIC_BASE_URL", "https://fixture.invalid")
    _, sub = subscription
    push_device.enroll(push_device.start_pairing(), sub)
    clock = time.time()
    sent = []
    monkeypatch.setattr(
        handoff_alerts,
        "waiting",
        lambda now: [
            (
                "4.revision",
                clock + 10000,
                "https://fixture.invalid/operator/311#4.example",
            )
        ],
    )
    monkeypatch.setattr(
        handoff_alerts, "send_message", lambda *_: pytest.fail("Duplicate channel")
    )
    monkeypatch.setattr(
        push_notices, "deliver", lambda data: sent.append(data["message"]) or "accepted"
    )
    first = handoff_alerts.dispatch(clock)
    assert first["accepted"] == 1 and first["displayed"] == 0
    push_notices.acknowledge(sent[0]["topic"], sent[0]["token"], "shown")
    second = handoff_alerts.dispatch(clock + 60)
    assert second["accepted"] == 0 and second["displayed"] == 1 and len(sent) == 1
    assert handoff_alerts.dispatch(clock + 3000)["accepted"] == 1 and len(sent) == 2


def test_expired_pairing_and_removed_subscription(monkeypatch, subscription):
    _, sub = subscription
    code = push_device.start_pairing()
    with push_device.edit("device") as data:
        data["pairing"]["expires"] = 1
    with pytest.raises(PermissionError):
        push_device.enroll(code, sub)
    push_device.enroll(push_device.start_pairing(), sub)
    device = push_device.active()
    session = Mock()
    expired = requests.Response()
    expired.status_code = 410
    expired._content = b"gone"
    session.post.return_value = expired
    data = {
        "private_key": device["private_key"],
        "subscription": sub,
        "contact": "https://fixture.invalid",
        "topic": "t",
        "ttl": 60,
        "message": {"body": "fixture"},
    }
    assert push_sender.send(data, session=session) == "subscription_expired"


def test_only_definitively_expired_push_falls_back_to_one_opted_in_text(
    monkeypatch, subscription
):
    _, sub = subscription
    push_device.enroll(push_device.start_pairing(), sub)
    sent = []
    clock = time.time()
    monkeypatch.setenv("PUBLIC_BASE_URL", "https://fixture.invalid")
    monkeypatch.setattr(handoff_alerts, "recipient", lambda: "+12125550101")
    monkeypatch.setattr(
        handoff_alerts,
        "waiting",
        lambda now: [("sample", clock + 10000, "https://fixture.invalid/operator/311")],
    )
    monkeypatch.setattr(
        handoff_alerts, "send_message", lambda *args: sent.append(args) or "SMS"
    )
    monkeypatch.setattr(push_notices, "deliver", lambda data: "acceptance_unknown")
    assert handoff_alerts.dispatch(clock)["delivery_errors"] and not sent
    monkeypatch.setattr(push_notices, "deliver", lambda data: "subscription_expired")
    assert handoff_alerts.dispatch(clock + 901)["messages_fallback"] and len(sent) == 1
    assert handoff_alerts.dispatch(clock + 902)["accepted"] == 0 and len(sent) == 1
