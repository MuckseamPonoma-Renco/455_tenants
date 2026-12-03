from datetime import datetime
import json
import time
from types import SimpleNamespace
from uuid import uuid4
from zoneinfo import ZoneInfo

import pytest

from packages import db
from packages.incident import source_observation as facts
from packages.nyc311 import handoff, owner_history, phone_browser, portal_worker
from packages.sheets import sync


@pytest.fixture
def historical(client, monkeypatch):
    monkeypatch.setenv("SOURCE_OBSERVATIONS_REQUIRED", "1")
    monkeypatch.setenv("PUBLIC_UPDATES_CHAT_NAMES", "Fixture")
    monkeypatch.setenv("MOBILE_FILER_TOKEN", "a-fixture-owner-key-" + "x" * 32)
    monkeypatch.setenv("AUTO_FILE_MAX_INCIDENT_AGE_HOURS", "24")
    ny = ZoneInfo("America/New_York")
    day = "2024-04-12"
    items = [
        ("first", "06:26", "South elevator is out."),
        ("second", "06:27", "South lift is down."),
        (
            "last",
            "19:57",
            "I was stuck in an elevator for some minutes and used the call button. Then it started moving again.",
        ),
    ]
    with db.get_session() as s:
        inc = db.Incident(
            incident_id="fixture-incident",
            category="elevator",
            status="closed",
            title="Fixture reports",
            proof_refs="first,second,last",
        )
        s.add(inc)
        s.flush()
        for mid, clock, words in items:
            stamp = datetime.fromisoformat(day + "T" + clock).replace(tzinfo=ny)
            raw = db.RawMessage(
                message_id=mid,
                chat_name="Fixture",
                source="whatsapp_web",
                text=words,
                sender_hash=mid,
                ts_iso=stamp.isoformat(),
                ts_epoch=int(stamp.timestamp()),
            )
            observation = facts.deterministic_live_observation(words)
            assert observation
            s.add(raw)
            s.flush()
            s.add(
                db.MessageDecision(
                    message_id=mid,
                    incident_id=inc.incident_id,
                    chosen_source="audited_source_observation",
                    category="elevator",
                    is_issue=True,
                    final_json=json.dumps({"observation": observation}),
                )
            )
        base = {
            "incident_id": inc.incident_id,
            "building": {
                "street_address": "123 TEST ST",
                "borough": "BROOKLYN",
                "zip": "11218",
                "full_address": "123 TEST ST, BROOKLYN, NY, 11218",
            },
            "incident": {"start_ts": day + "T06:27:00-04:00"},
            "source_evidence": {
                "message_id": "second",
                "source_sha256": facts.source_hash(items[1][2]),
            },
            "description": "South lift is down.",
        }
        job = db.FilingJob(
            incident_id=inc.incident_id,
            dedupe_key="expired-fixture",
            state="skipped",
            filing_channel="portal_playwright",
            complaint_type="Elevator",
            form_target="fixture",
            payload_json=json.dumps(base),
            attempts=1,
            notes="human verification required; no final submission click occurred",
        )
        s.add(job)
        s.commit()
        return (
            day,
            [m for m, _, _ in items],
            [job.job_id],
            "A morning outage and a passenger stop that evening. The car moved again.",
        )


def test_historical_group_is_owner_only_and_real_receipt_marks_just_last_source(
    client, historical, monkeypatch
):
    args = historical
    with db.get_session() as s:
        preview = owner_history.prepare(s, *args, time.time(), preview=True)
        assert preview.job_id is None and s.query(db.FilingJob).count() == 1
        j = owner_history.prepare(s, *args, time.time())
        s.commit()
        jid = j.job_id
        proof = {"Authorization": "Bearer " + handoff.token(j)}
        assert owner_history.prepare(s, *args, time.time()).job_id == jid
        assert handoff.deadline(j) > time.time() and parse_observed(j)[
            "start_ts"
        ].startswith("2024-04-12")
    assert portal_worker.run_portal_filing_once(verify_lookup=False)["job"] is None
    base = f"/operator/311/{jid}"
    v = client.get(base, headers=proof).json()
    assert v["can_open"] and not v["mac_available"]
    assert client.post(base + "/open", headers=proof).status_code == 409
    tab = {"attempt": str(uuid4())}
    start = client.post(base + "/safari/start", headers=proof, json=tab).json()
    assert (
        datetime.fromisoformat(start["observed"].replace("Z", "+00:00"))
        .astimezone(ZoneInfo("America/New_York"))
        .strftime("%H:%M")
        == "19:57"
    )
    assert client.post(
        base + "/safari/submit-permission", headers=proof, json=tab
    ).json()["granted"]
    number = "311-12345678"
    stamp = datetime.now(ZoneInfo("America/New_York")).strftime("%m/%d/%Y, %I:%M %p")
    lookup = SimpleNamespace(
        found=True,
        status="Open",
        service_request_number=number,
        page_text=f"SR Number\n{number}\nSR Status\nOpen\nDate Reported\n{stamp}\nProblem\nElevator\nSR Address\n{v['address']}",
    )
    monkeypatch.setattr(
        phone_browser, "lookup_service_request_status", lambda *_, **__: lookup
    )
    monkeypatch.setattr("packages.worker_jobs._safe_sync_sheets", lambda: None)
    client.post(
        base + "/safari/receipt",
        headers=proof,
        json={**tab, "number": number, "summary_id": str(uuid4())},
    ).raise_for_status()
    assert client.get(base, headers=proof).json()["receipt"] == number
    with db.get_session() as s:
        j = s.get(db.FilingJob, jid)
        original = s.get(db.FilingJob, args[2][0])
        case = s.query(db.ServiceRequestCase).one()
        assert (
            j.state == "submitted"
            and original.state == "skipped"
            and case.filing_job_id == jid
            and original.attempts == 1
        )
        assert owner_history.prepare(s, *args, time.time()).job_id == jid
        assert (
            json.loads(case.raw_status_json)["source_audit"]["public_anchor"][
                "message_id"
            ]
            == "last"
        )
        inc = j.incident
        mids = args[1]
        raws = {mid: s.get(db.RawMessage, mid) for mid in mids}
        rows = sync._observation_update_rows(
            [inc],
            raws,
            {inc.incident_id: [case]},
            {"fixture"},
            {inc.incident_id: mids},
            {mid: s.get(db.MessageDecision, mid) for mid in mids},
            {mid: inc for mid in mids},
            filing_jobs_by_id={jid: j},
        )
        assert len(rows) == 3
        linked = [r for r in rows if number in r[3]]
        assert len(linked) == 1 and linked[0][0] == "2024-04-12 07:57 PM"


def parse_observed(job):
    return json.loads(job.payload_json)["incident"]


def test_owner_renewal_reuses_only_untouched_group_and_rotates_its_link(
    client, historical
):
    now = time.time()
    with db.get_session() as s:
        job = owner_history.prepare(s, *historical, now - 90000)
        s.commit()
        jid, original_date = job.job_id, job.created_at
        old_token = handoff.token(job)
        original = json.loads(job.payload_json)
        with pytest.raises(ValueError, match="expired"):
            owner_history.validate(s, job, now)
        assert not owner_history.waiting_for_alert(s, now)
        assert (
            owner_history.prepare(
                s, *historical, now, preview=True, renew_expired=True
            ).job_id
            == jid
        )
        assert handoff.token(job) == old_token
        assert not handoff.view(s, job, now)["can_open"]
        renewed = owner_history.prepare(s, *historical, now, renew_expired=True)
        s.commit()
        payload = owner_history.validate(s, renewed, now)
        assert renewed.job_id == jid and renewed.created_at == original_date
        assert renewed.state == owner_history.READY and not renewed.attempts
        assert owner_history.deadline(renewed) == int(now) + 86400
        assert owner_history.waiting_for_alert(s, now)
        new_token = handoff.token(renewed)
        assert new_token != old_token
        assert "renewed_at" in payload["owner_history"]
        del payload["owner_history"]["renewed_at"]
        assert payload == original
        assert (
            handoff.token(
                owner_history.prepare(s, *historical, now + 60, renew_expired=True)
            )
            == new_token
        )
        assert s.query(db.FilingJob).count() == 2
    url = f"/operator/311/{jid}"
    assert (
        client.get(url, headers={"Authorization": "Bearer " + old_token}).status_code
        == 403
    )
    assert client.get(url, headers={"Authorization": "Bearer " + new_token}).json()[
        "can_open"
    ]


def test_explicit_renewal_stops_for_changed_sources_or_possible_filing(
    client, historical
):
    now = time.time()
    with db.get_session() as s:
        job = owner_history.prepare(s, *historical, now - 90000)
        s.commit()
        original = job.payload_json
        job.notes += " | final submit armed"
        s.flush()
        with pytest.raises(ValueError, match="reconciled"):
            owner_history.prepare(s, *historical, now, renew_expired=True)
        s.rollback()
        s.get(db.RawMessage, "last").text += " changed"
        s.flush()
        with pytest.raises(ValueError):
            owner_history.prepare(s, *historical, now, renew_expired=True)
        assert job.payload_json == original


def test_history_requires_same_day_no_previous_submission_and_matching_source(
    client, historical
):
    day, ids, jobs, description = historical
    with db.get_session() as s:
        with pytest.raises(ValueError, match="day"):
            owner_history.prepare(s, "2024-04-13", ids, jobs, description, time.time())
        original = s.get(db.FilingJob, jobs[0])
        original.notes += " | final submit armed"
        s.flush()
        with pytest.raises(ValueError, match="pre-submission"):
            owner_history.prepare(s, day, ids, jobs, description, time.time())
        s.rollback()
        j = owner_history.prepare(s, day, ids, jobs, description, time.time())
        s.commit()
        with pytest.raises(ValueError, match="already"):
            owner_history.prepare(
                s, day, ids[:2], jobs, "Overlapping complaint", time.time()
            )
        with pytest.raises(ValueError, match="expired"):
            owner_history.validate(s, j, handoff.deadline(j) + 1)
        raw = s.get(db.RawMessage, "last")
        raw.text += " A material correction."
        s.flush()
        with pytest.raises(ValueError):
            owner_history.validate(s, j, time.time())
