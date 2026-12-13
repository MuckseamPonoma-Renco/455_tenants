from datetime import datetime, timezone
import json
from types import SimpleNamespace
import time
from zoneinfo import ZoneInfo

import pytest

from apps.api.routers import verification
from packages.db import FilingJob, ServiceRequestCase, get_session
from packages.nyc311 import (
    handoff,
    handoff_alerts,
    portal,
    portal_worker,
    filing_health,
    push_device,
    phone_browser,
)


def test_enrolled_phone_icon_recovers_only_actionable_or_reserved_work(client, held):
    job_id, headers, _ = held
    phone_secret = "phone-fixture-" + "x" * 28
    with push_device.edit("device") as data:
        data["browser"] = {
            "credential": push_device.digest(phone_secret),
            "subscription": {"endpoint": "fixture"},
        }
    phone = {"Authorization": "Bearer " + phone_secret}
    url = "/operator/311-push/work"
    assert client.get(url).status_code == 403
    assert client.get(url, headers=headers).status_code == 403
    response = client.get(url, headers=phone)
    assert response.headers["Cache-Control"] == "no-store"
    (item,) = response.json()["items"]
    assert item["url"] == f"/operator/311#{job_id}." + headers[
        "Authorization"
    ].removeprefix("Bearer ")
    assert client.get(url, headers=phone).json() == response.json()
    from packages.db import RawMessage
    with get_session() as s:
        source = s.get(RawMessage, json.loads(s.get(FilingJob, job_id).payload_json)["source_evidence"]["message_id"])
        s.add(RawMessage(message_id="later-unreviewed", sender_hash="resident",
                         chat_name=source.chat_name, ts_epoch=source.ts_epoch + 1,
                         text="The button still does nothing.", source=source.source))
        s.commit()
    assert client.get(url, headers=phone).json() == {"items": [], "pending_source_reviews": 1}
    held_view = client.get(f"/operator/311/{job_id}", headers=headers).json()
    assert held_view["pending_source_review"] and not held_view["can_open"]
    with get_session() as s:
        s.delete(s.get(RawMessage, "later-unreviewed"))
        s.commit()
    assert client.get(url, headers=phone).json() == response.json()
    with get_session() as s:
        job = s.get(FilingJob, job_id)
        assert job.state == "awaiting_human_verification"
        assert handoff.phone_work(s, handoff.deadline(job) + 1) == []
    assert client.post(f"/operator/311/{job_id}/phone", headers=headers).json()[
        "owner_filing"
    ]
    assert client.get(url, headers=phone).json()["items"] == [item]
    with get_session() as s:
        job = s.get(FilingJob, job_id)
        job.state = "submission_unknown"
        s.commit()
    pending = client.get(f"/operator/311/{job_id}", headers=headers).json()
    assert pending["owner_filing"] and not pending["can_file"]
    with get_session() as s:
        job = s.get(FilingJob, job_id)
        job.notes = "independent unresolved submission"
        s.commit()
    assert client.get(url, headers=phone).json() == {"items": []}
    with get_session() as s:
        s.get(FilingJob, job_id).state = "submitted"
        s.add(ServiceRequestCase(filing_job_id=job_id, service_request_number="311-11111111", source="manual_chat"))
        s.commit()
    assert client.get(url, headers=phone).json() == {"items": []}


@pytest.mark.parametrize("city_advanced", [False, True])
def test_safari_claim_click_and_delayed_city_receipt(
    client, held, monkeypatch, city_advanced
):
    from uuid import uuid4

    job_id, auth, _ = held
    base = f"/operator/311/{job_id}"
    api = base + "/safari/"
    tab = {"attempt": str(uuid4())}
    assert client.post(api + "start", json=tab).status_code == 403
    assert (
        client.post(
            api + "start", json={**tab, "tap": str(uuid4())}, headers=auth
        ).status_code
        == 425
    )
    assert client.get(base, headers=auth).json()["can_open"]
    start = client.post(api + "start", json=tab, headers=auth)
    assert start.status_code == 200, start.text
    assert start.json()["description"] and start.json()["building"]["zip"]
    assert client.post(api + "start", json=tab, headers=auth).json() == start.json()
    assert (
        client.post(
            api + "start", json={"attempt": str(uuid4())}, headers=auth
        ).status_code
        == 409
    )
    view = client.get(base, headers=auth).json()
    assert view["safari_filing"] and not view["can_file"]
    assert not view["safari_review_ready"]
    other_tab = {"attempt": str(uuid4())}
    assert client.post(api + "review-ready", headers=auth, json=other_tab).status_code == 409
    for _ in range(2):
        assert client.post(api + "review-ready", headers=auth, json=tab).status_code == 200
    assert client.get(base, headers=auth).json()["safari_review_ready"]
    with get_session() as s:
        assert s.get(FilingJob, job_id).notes.count("Safari review ready=") == 1
    assert portal_worker.run_portal_filing_once(verify_lookup=False)["job"] is None
    if not city_advanced:
        with monkeypatch.context() as patch:
            patch.setattr(handoff, "live_source_hold", lambda *_: "newer outage status")
            assert (
                client.post(
                    api + "submit-permission", json=tab, headers=auth
                ).status_code
                == 409
            )
        assert client.post(
            api + "submit-permission", json=tab, headers=auth
        ).json() == {"granted": True}
        assert (
            client.post(api + "submit-permission", json=tab, headers=auth).status_code
            == 409
        )
    receipt = {**tab, "number": "311-12345678", "summary_id": str(uuid4())}

    def offline(*_, **__):
        raise OSError("city lookup temporarily offline")

    monkeypatch.setattr(phone_browser, "lookup_service_request_status", offline)
    assert (
        client.post(
            api + "receipt", json={**receipt, "attempt": str(uuid4())}, headers=auth
        ).status_code
        == 409
    )
    assert (
        client.post(api + "receipt", json=receipt, headers=auth).json()["state"]
        == "verifying_receipt"
    )
    assert (
        client.post(
            api + "receipt", json={**receipt, "number": "311-88888888"}, headers=auth
        ).status_code
        == 409
    )
    assert client.get(base, headers=auth).json()["phone_receipt_pending"]
    monkeypatch.setattr(verification, "lookup_service_request_status", lambda *_, **__: None)
    competing = client.post(base + "/receipt", headers=auth, json={
        "number": "311-88888888", "issued_to_me_for_this_report": True,
    })
    assert competing.status_code == 409 and "different city receipt" in competing.json()["detail"]
    stamp = datetime.now(ZoneInfo("America/New_York")).strftime("%m/%d/%Y, %I:%M %p")

    def lookup(address):
        return SimpleNamespace(
            found=True,
            status="Open",
            service_request_number=receipt["number"],
            page_text=f"SR Number\n{receipt['number']}\nSR Status\nOpen\nDate Reported\n{stamp}\nProblem\nElevator\nSR Address\n{address}",
        )

    monkeypatch.setattr(
        phone_browser,
        "lookup_service_request_status",
        lambda *_, **__: lookup("different address"),
    )
    phone_browser.reconcile_waiting()
    assert client.get(base, headers=auth).json()["state"] == "submission_unknown"
    monkeypatch.setattr(
        phone_browser,
        "lookup_service_request_status",
        lambda *_, **__: lookup(view["address"]),
    )
    refreshes = []
    monkeypatch.setattr(
        "packages.worker_jobs._safe_sync_sheets", lambda: refreshes.append(True)
    )
    phone_browser.reconcile_waiting()
    phone_browser.reconcile_waiting()
    assert refreshes == [True]
    assert (
        client.post(api + "receipt", json=receipt, headers=auth).json()["state"]
        == "submitted"
    )
    assert client.get(base, headers=auth).json()["receipt"] == receipt["number"]
    with get_session() as s:
        assert s.query(FilingJob).count() == s.query(ServiceRequestCase).count() == 1
        assert s.query(ServiceRequestCase).one().source == "owner_safari_receipt"


@pytest.fixture
def held(client, tmp_path, monkeypatch, request):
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
    batch = {
        "items": [
            {
                "chat_name": "Tenants",
                "sender": "Fixture tenant",
                "ts_epoch": ts,
                "ts_iso": datetime.fromtimestamp(ts, timezone.utc).isoformat(),
                "text": getattr(request, "param", "North lift out."),
            }
        ]
    }
    intake = "/ingest/whatsapp_web_batch"
    api_auth = {"Authorization": "Bearer test-token"}
    assert client.post(intake, json=batch, headers=api_auth).json()["inserted"] == 1
    assert client.post(intake, json=batch, headers=api_auth).json()["inserted"] == 0

    def challenge(*args, **kwargs):
        raise portal.PortalHumanVerificationRequired(reason="captcha")

    monkeypatch.setattr(portal_worker, "submit_elevator_complaint", challenge)
    result = portal_worker.run_portal_filing_once(verify_lookup=False)
    assert result["state"] == "awaiting_human_verification"
    assert len(sent) == 1 and sent[0][0] == "+12125550101"
    job_id, key = sent[0][1].split("#")[-1].split(".")
    return int(job_id), {"Authorization": "Bearer " + key}, sent


@pytest.mark.parametrize("held", ["Good morning, no north elevator"], indirect=True)
def test_new_named_outage_creates_one_source_linked_city_review(client, held):
    from packages.db import MessageDecision, RawMessage
    from packages.incident.source_observation import source_hash

    job_id, headers, notices = held
    with get_session() as s:
        raw = s.query(RawMessage).one()
        decision = s.get(MessageDecision, raw.message_id)
        job = s.query(FilingJob).one()
        payload = json.loads(job.payload_json)
        assert decision.auto_file_candidate and job.job_id == job_id
        assert payload["source_evidence"]["message_id"] == raw.message_id
        assert payload["source_evidence"]["source_sha256"] == source_hash(raw.text)
        assert payload["incident"]["asset"] == "elevator_north"
        assert (
            datetime.fromisoformat(
                payload["incident"]["start_ts"].replace("Z", "+00:00")
            ).timestamp()
            == raw.ts_epoch
        )
    assert (
        len(notices) == 1
        and client.get(f"/operator/311/{job_id}", headers=headers).json()["can_open"]
    )


def test_owner_phone_mode_alerts_committed_whatsapp_job_without_a_portal_attempt(
    client, tmp_path, monkeypatch
):
    from packages.nyc311 import planner, push_notices

    monkeypatch.setenv("NYC311_PHONE_REVIEW_FIRST", "1")
    monkeypatch.setenv("NYC311_HANDOFF_DIR", str(tmp_path / "handoff"))
    monkeypatch.setenv("SOURCE_OBSERVATIONS_REQUIRED", "1")
    monkeypatch.setenv("PUBLIC_UPDATES_CHAT_NAMES", "Tenants")
    monkeypatch.setenv("PUBLIC_BASE_URL", "https://fixture.invalid")
    monkeypatch.setenv("MOBILE_FILER_TOKEN", "private-fixture-token-" + "x" * 30)
    monkeypatch.setenv("AUTO_FILE_MAX_INCIDENT_AGE_HOURS", "24")
    with push_device.edit("device") as device:
        device["private_key"] = "offline fixture"
        device["browser"] = {
            "credential": push_device.digest("fixture-device"),
            "subscription": {"endpoint": "fixture"},
            "safari_checked_at": time.time(),
        }
    notices = []

    def deliver(data):
        with get_session() as s:
            assert s.query(FilingJob).one().state == planner.OWNER_REVIEW_READY
        notices.append(data["message"])
        return "accepted"

    monkeypatch.setattr(push_notices, "deliver", deliver)
    monkeypatch.setattr(
        portal_worker,
        "submit_elevator_complaint",
        lambda *a, **k: pytest.fail("The Mac attempted submission"),
    )
    stamp = int(time.time()) - 40
    batch = {
        "items": [
            {
                "chat_name": "Tenants",
                "sender": "Fixture tenant",
                "ts_epoch": stamp,
                "ts_iso": datetime.fromtimestamp(stamp, timezone.utc).isoformat(),
                "text": "Good morning, no north elevator",
            }
        ]
    }
    for inserted in (1, 0):
        assert (
            client.post(
                "/ingest/whatsapp_web_batch",
                headers={"Authorization": "Bearer test-token"},
                json=batch,
            ).json()["inserted"]
            == inserted
        )
    assert len(notices) == 1 and notices[0]["safari"]
    jid, key = notices[0]["url"].split("#")[-1].split(".")
    assert client.get(
        "/operator/311/" + jid, headers={"Authorization": "Bearer " + key}
    ).json()["can_open"]
    assert handoff_alerts.dispatch()["accepted"] == 0
    assert portal_worker.run_portal_filing_once(verify_lookup=False)["job"] is None
    with get_session() as s:
        assert s.query(FilingJob).one().attempts == 0
        assert filing_health.snapshot(s)["ready_for_owner"] == 1


def test_phone_preference_recovers_a_verified_unattempted_mac_draft(client, held, monkeypatch):
    from packages.nyc311 import planner

    job_id, auth, _ = held
    monkeypatch.setenv("NYC311_PHONE_REVIEW_FIRST", "1")
    with get_session() as session:
        job = session.get(FilingJob, job_id)
        job.state = "pending"
        job.attempts = 0
        job.last_error = None
        session.commit()
        claimed, _ = planner.claim_next_job(session)
        session.commit()
        assert claimed is None
        assert job.state == planner.OWNER_REVIEW_READY
        assert job.attempts == 0
    assert client.get(f"/operator/311/{job_id}", headers=auth).json()["can_open"]


def test_paired_phone_can_move_only_its_unreviewed_draft_once(client, held):
    from uuid import uuid4

    job_id, auth, _ = held
    base = f"/operator/311/{job_id}"
    api = base + "/safari/"
    device = "fixture-paired-owner-" + "x" * 24
    with push_device.edit("device") as data:
        data["browser"] = {
            "credential": push_device.digest(device),
            "subscription": {"endpoint": "fixture"},
        }
    paired = {**auth, "X-311-Device": device}
    first, second, third = (str(uuid4()) for _ in range(3))
    initial = client.post(
        api + "start", headers=auth, json={"attempt": first, "resumable": True}
    ).json()
    revision = client.get(base, headers=auth).json()["safari_resume_revision"]
    transfer = {"attempt": second, "revision": revision}
    assert client.get(api + "resume", headers=paired).status_code == 405
    assert client.post(api + "resume", headers=auth, json=transfer).status_code == 403
    assert (
        client.post(
            api + "start", headers=auth, json={"attempt": second, "resume": True}
        ).status_code
        == 425
    )
    assert client.post(api + "resume", headers=paired, json=transfer).status_code == 200
    assert client.post(api + "resume", headers=paired, json=transfer).status_code == 200
    assert client.get(base, headers=auth).json()["safari_resume_revision"] == revision
    resumed = client.post(
        api + "start", headers=auth, json={"attempt": second, "resume": True}
    ).json()
    assert resumed == initial
    assert (
        client.post(
            api + "resume", headers=paired, json={**transfer, "attempt": third}
        ).status_code
        == 409
    )
    for action in ("before-review", "review-ready", "submit-permission"):
        assert (
            client.post(api + action, headers=auth, json={"attempt": first}).status_code
            == 409
        )
    next_revision = client.get(base, headers=auth).json()["safari_resume_revision"]
    assert (
        client.post(
            api + "before-review", headers=auth, json={"attempt": second}
        ).status_code
        == 200
    )
    assert not client.get(base, headers=auth).json()["safari_resume_revision"]
    assert (
        client.post(
            api + "resume",
            headers=paired,
            json={"attempt": third, "revision": next_revision},
        ).status_code
        == 409
    )
    assert (
        client.post(
            api + "start", headers=auth, json={"attempt": second, "resume": True}
        ).status_code
        == 409
    )
    assert (
        client.post(
            api + "review-ready", headers=auth, json={"attempt": second}
        ).status_code
        == 200
    )
    with get_session() as s:
        assert (
            s.query(FilingJob).count() == 1 and s.query(ServiceRequestCase).count() == 0
        )


def test_review_wins_over_an_unused_move_and_old_clients_stay_bound(client, held):
    from uuid import uuid4

    job_id, auth, _ = held
    base = f"/operator/311/{job_id}"
    original, replacement = str(uuid4()), str(uuid4())
    assert (
        client.post(
            base + "/safari/start", headers=auth, json={"attempt": original}
        ).status_code
        == 200
    )
    assert not client.get(base, headers=auth).json()["safari_resume_revision"]
    with get_session() as s:
        job = s.get(FilingJob, job_id)
        phone_browser.remember(job, "Safari transferable tab", original)
        s.commit()
    revision = client.get(base, headers=auth).json()["safari_resume_revision"]
    with get_session() as s:
        job = s.get(FilingJob, job_id)
        phone_browser.authorize_pre_review_move(
            s, job, replacement, revision, time.time()
        )
        s.commit()
    assert (
        client.post(
            base + "/safari/before-review", headers=auth, json={"attempt": original}
        ).status_code
        == 200
    )
    assert (
        client.post(
            base + "/safari/start",
            headers=auth,
            json={"attempt": replacement, "resume": True},
        ).status_code
        == 409
    )
    assert (
        client.post(
            base + "/safari/review-ready", headers=auth, json={"attempt": original}
        ).status_code
        == 200
    )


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


@pytest.mark.parametrize("safari", [False, True])
def test_phone_owner_fences_worker_and_saves_only_matching_issued_receipt(
    client, held, monkeypatch, safari
):
    jid, auth, _ = held
    url = f"/operator/311/{jid}"
    assert (
        client.post(
            url + "/phone", headers={"Authorization": "Bearer " + "0" * 64}
        ).status_code
        == 403
    )
    from uuid import uuid4

    tab = {"attempt": str(uuid4())}
    if safari:
        assert client.post(url + "/safari/start", headers=auth, json=tab).status_code == 200
        assert client.post(url + "/safari/review-ready", headers=auth, json=tab).status_code == 200
    else:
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
    if safari:
        summary = {**tab, "number": receipt["number"], "summary_id": str(uuid4())}
        assert client.post(url + "/safari/receipt", headers=auth, json=summary).json()["state"] == "submitted"
        summary["number"] = "311-88888888"
        assert client.post(url + "/safari/receipt", headers=auth, json=summary).status_code == 409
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


def test_recent_receipt_uses_city_time_for_automatically_captured_and_recovered_numbers(held):
    jid, _, _ = held
    with get_session() as s:
        job = s.get(FilingJob, jid)
        job.state = "submitted"
        def case(job_id, number, filed_at, source):
            return ServiceRequestCase(filing_job_id=job_id, service_request_number=number,
                                      submitted_at=filed_at, source=source)
        s.add(case(jid, "311-11111111", "2026-12-08T18:04:00+00:00", "owner_phone_receipt"))
        s.flush()
        assert handoff.last_verified_phone_case(s)["last_verified_case"] == "311-11111111"
        # Same job can only have one case; an earlier job was recovered second.
        clone = FilingJob(dedupe_key="older", incident_id=job.incident_id, state="submitted")
        s.add(clone)
        s.flush()
        s.add(case(clone.job_id, "311-22222222", "2026-12-07T16:00:00+00:00", "owner_safari_receipt"))
        s.flush()
        assert handoff.last_verified_phone_case(s) == {
            "last_verified_case": "311-11111111", "last_case_filed_at": "2026-12-08T18:04:00+00:00"
        }
