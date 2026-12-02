from datetime import datetime, timezone
import json
from types import SimpleNamespace
import time
from zoneinfo import ZoneInfo

import pytest

from apps.api.routers import verification
from packages.db import FilingJob, RawMessage, ServiceRequestCase, get_session
from packages.incident.extractor import classify_and_upsert_incident
from packages.nyc311 import (
    handoff,
    handoff_alerts,
    portal,
    portal_worker,
    filing_health,
)


@pytest.fixture
def held(client, tmp_path, monkeypatch):
    monkeypatch.setenv("PUBLIC_BASE_URL", "https://fixture.invalid")
    monkeypatch.setenv("MOBILE_FILER_TOKEN", "fictional-operator-key-" + "x" * 32)
    monkeypatch.setenv("NYC311_HANDOFF_DIR", str(tmp_path / "alerts"))
    monkeypatch.setenv("SOURCE_OBSERVATIONS_REQUIRED", "1")
    monkeypatch.setenv("PUBLIC_UPDATES_CHAT_NAMES", "Tenants")
    monkeypatch.setenv("AUTO_FILE_MAX_INCIDENT_AGE_HOURS", "24")
    directory = handoff.directory()
    directory.mkdir(mode=0o700)
    f = directory / "recipient.json"
    f.write_text('{"phone":"+12125550101"}')
    f.chmod(0o600)
    sent = []
    monkeypatch.setattr(
        handoff_alerts, "send_message", lambda n, m: sent.append((n, m)) or "SMS"
    )
    ts = int(time.time()) - 60
    with get_session() as s:
        raw = RawMessage(
            message_id="synthetic-source",
            chat_name="Tenants",
            sender_hash="tenant",
            source="whatsapp_web",
            ts_epoch=ts,
            ts_iso=datetime.fromtimestamp(ts, timezone.utc).isoformat(),
            text="North lift out.",
        )
        s.add(raw)
        s.flush()
        classify_and_upsert_incident(s, raw, allow_filing_job=True)
        s.commit()

    def challenge(*args, **kwargs):
        raise portal.PortalHumanVerificationRequired(reason="captcha")

    monkeypatch.setattr(portal_worker, "submit_elevator_complaint", challenge)
    result = portal_worker.run_portal_filing_once(verify_lookup=False)
    assert result["state"] == "awaiting_human_verification"
    assert len(sent) == 1 and sent[0][0] == "+12125550101"
    job_id, key = sent[0][1].split("#")[-1].split(".")
    return int(job_id), {"Authorization": "Bearer " + key}, sent


def test_link_preview_stale_link_and_duplicate_open_do_not_submit(
    client, held, monkeypatch
):
    jid, auth, sent = held
    url = f"/operator/311/{jid}"
    card = client.get("/operator/311")
    assert (
        card.status_code == 200
        and card.headers["referrer-policy"] == "no-referrer"
        and b"Bearer " not in card.content
    )
    assert client.get(url).status_code == 403
    assert client.get(url, headers=auth).json()["can_open"]
    assert client.get(url + "/open", headers=auth).status_code == 405
    launched = []
    monkeypatch.setattr(
        verification, "open_mac", lambda j, rev: launched.append((j, rev))
    )
    assert client.post(url + "/open", headers=auth).status_code == 200
    assert launched[0][0] == jid
    bad = portal_worker.run_portal_filing_once(
        headless=False,
        resume_human_job_id=jid,
        resume_payload_sha256="wrong",
        human_verification_timeout_seconds=5,
    )
    assert bad["error"] == "handoff_payload_changed"

    def verified(payload, **kwargs):
        assert (
            kwargs["headless"] is False
            and kwargs["human_verification_timeout_seconds"] == 5
        )
        assert kwargs["before_submit"]()
        return SimpleNamespace(
            service_request_number="311-12345678",
            address_text="Fixture",
            address_id="fixture",
            login_used=True,
            review_screenshot_path=None,
            confirmation_screenshot_path=None,
        )

    monkeypatch.setattr(portal_worker, "submit_elevator_complaint", verified)
    actual = portal_worker.run_portal_filing_once(
        headless=False,
        resume_human_job_id=jid,
        resume_payload_sha256=launched[0][1],
        human_verification_timeout_seconds=5,
        verify_lookup=False,
    )
    assert actual.get("service_request_number") == "311-12345678"
    assert client.get(url, headers=auth).json()["receipt"] == "311-12345678"
    assert client.post(url + "/open", headers=auth).status_code == 409
    with get_session() as s:
        assert (
            s.query(ServiceRequestCase).count() == 1
            and s.get(FilingJob, jid).attempts == 1
        )


def test_phone_owner_fences_worker_and_saves_only_matching_issued_receipt(
    client, held, monkeypatch
):
    jid, auth, _ = held
    url = f"/operator/311/{jid}"
    assert (
        client.post(
            url + "/phone", headers={"Authorization": "Bearer " + "0" * 64}
        ).status_code
        == 403
    )
    assert client.post(url + "/phone", headers=auth).json()["owner_filing"]
    assert client.post(url + "/phone", headers=auth).json()["owner_filing"]
    assert portal_worker.run_portal_filing_once()["job"] is None
    assert client.post(url + "/open", headers=auth).status_code == 409
    receipt = {"number": "311-12345678", "issued_to_me_for_this_report": True}
    payload = client.get(url, headers=auth).json()
    stamp = datetime.now(ZoneInfo("America/New_York")).strftime("%m/%d/%Y, %I:%M %p")

    def lookup(address, day):
        return SimpleNamespace(
            found=True,
            service_request_number=receipt["number"],
            status="Open",
            page_text=f"SR Number\n{receipt['number']}\nSR Status\nOpen\nDate Reported\n{day}\nProblem\nElevator\nSR Address\n{address}",
        )

    for address, day in [
        ("different building", stamp),
        (payload["address"], "01/01/2020, 10:00 AM"),
    ]:
        monkeypatch.setattr(
            verification,
            "lookup_service_request_status",
            lambda *a, **kw: lookup(address, day),
        )
        assert (
            client.post(url + "/receipt", json=receipt, headers=auth).status_code == 409
        )
    monkeypatch.setattr(
        verification,
        "lookup_service_request_status",
        lambda *a, **kw: lookup(payload["address"], stamp),
    )
    assert (
        client.post(url + "/receipt", json=receipt, headers=auth).json()["receipt"]
        == receipt["number"]
    )
    assert (
        client.post(url + "/receipt", json=receipt, headers=auth).json()["receipt"]
        == receipt["number"]
    )
    with get_session() as s:
        case = s.query(ServiceRequestCase).one()
        assert s.get(FilingJob, jid).state == "submitted"
        assert (
            json.loads(case.raw_status_json)["observed_service_request_number"]
            == receipt["number"]
        )


def test_alerts_survive_restart_retry_and_escalate_only_current_job(held, monkeypatch):
    jid, _, sent = held
    with get_session() as s:
        end = handoff.deadline(s.get(FilingJob, jid))
    assert handoff_alerts.dispatch()["accepted"] == 0

    def broken(n, m):
        raise RuntimeError("offline")

    monkeypatch.setattr(handoff_alerts, "send_message", broken)
    assert handoff_alerts.dispatch(end - 7100)["delivery_errors"] == 1
    monkeypatch.setattr(
        handoff_alerts, "send_message", lambda n, m: sent.append((n, m)) or "SMS"
    )
    assert handoff_alerts.dispatch(end - 7000)["accepted"] == 0
    assert (
        handoff_alerts.dispatch(end - 6100)["accepted"] == 1
        and "Reminder" in sent[-1][1]
    )
    assert handoff_alerts.dispatch(end - 6000)["accepted"] == 0
    assert handoff_alerts.dispatch(end + 1)["accepted"] == 0
    assert len(sent) == 2
    assert not any(
        sent[0][0] in p.read_text() for p in handoff.directory().glob("alerts*.json")
    )


def test_expiration_is_visible_and_an_old_link_never_reopens(client, held):
    jid, auth, _ = held
    with get_session() as s:
        j = s.get(FilingJob, jid)
        j.state = "skipped"
        s.commit()
        health = filing_health.snapshot(s)
        assert (
            health["needs_human"] == 0 and health["verification_skipped_last_7d"] == 1
        )
    assert client.post(f"/operator/311/{jid}/phone", headers=auth).status_code == 409
    assert client.get(f"/operator/311/{jid}", headers=auth).json()["can_open"] is False
