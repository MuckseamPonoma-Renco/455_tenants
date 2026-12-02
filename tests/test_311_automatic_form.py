from datetime import datetime, timezone
import json
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest
from playwright.sync_api import sync_playwright

from packages.db import FilingJob, RawMessage, MessageDecision, ServiceRequestCase, get_session
from packages.nyc311 import form_contract, portal, portal_worker

BASE = "https://portal.311.nyc.gov"
SUMMARY = "/sr-summary/?id=11111111-abcd-4444-abcd-111111111111"
NUMBER = "311-12345678"


@pytest.fixture(scope="module")
def browser():
    with sync_playwright() as pw:
        if not Path(pw.chromium.executable_path).is_file():
            pytest.skip("Local Chromium required")
        b = pw.chromium.launch()
        yield b
        b.close()


@pytest.mark.parametrize("scenario", ["issued", "disabled", "stale_source", "tampered_during_fence",
                                      "ambiguous", "old_receipt", "wrong_route", "human_challenge",
                                      "details_link", "conflicting_link", "delayed_enable", "owner_advanced",
                                      "owner_verified", "source_changed_during_verification"])
def test_fenced_modern_submission_on_offline_pages(browser, tmp_path, scenario, monkeypatch):
    fields = {"Problem":"Elevator", "Problem Detail":"Not Working", "Additional Details":"Bldg w/ Multiple Devices",
              "Description":"Fixture outage", "Address":"123 TEST ST, BROOKLYN",
              "Would you like to stay anonymous?":"Yes, I want to stay anonymous", "Date/Time Observed":"02/15/2024 02:14 PM"}
    review = "".join(f"<section><label>{key}</label><br><span>{value}</span></section>" for key, value in fields.items())
    target = "/somewhere-else/" if scenario == "wrong_route" else SUMMARY
    review += f"""<a href='/SignOut'>Sign out</a><button {'disabled' if scenario=='disabled' else ''}
        onclick="location.href='{target}'">Complete and Submit</button>"""
    if scenario == "delayed_enable":
        review += "<script>const final=document.querySelector('button'); final.disabled=true; setTimeout(()=>final.disabled=false,190)</script>"
    if scenario == "old_receipt":
        review += f"<p>Earlier SR {NUMBER}</p>"
    if scenario in {"human_challenge", "owner_advanced"}:
        review += "<iframe title='hCaptcha verification' src='/mock-challenge'></iframe>"
    result = f"<section id='sr-summary'>Service Request Number: {NUMBER}</section>"
    if scenario in {"details_link", "conflicting_link"}:
        link = f"<a href='/sr-details/?srnum={NUMBER}'>View Details</a>"
        result = link if scenario == "details_link" else link + "<div>SR Number: 311-99999999</div>"
    if scenario == "ambiguous":
        result += "<div>SR Number: 311-99999999</div>"
    review_url = BASE + "/servicerequest-create/review"
    context = browser.new_context(service_workers="block")
    visits = []
    def local(route):
        url = route.request.url
        visits.append(url)
        html = "<h1>" + form_contract.HEADING + "</h1>" + review if url == review_url else result
        route.fulfill(body=html, content_type="text/html")
    context.route("**/*", local)
    page = context.new_page()
    try:
        page.goto(review_url)
        armed = []
        rechecked = []
        # Stand in for a person finishing verification. This entire browser
        # context serves fixture HTML, including its simulated city acknowledgement.
        simulated_owner = scenario in {"owner_verified", "source_changed_during_verification"}
        if simulated_owner:
            monkeypatch.setattr(portal, "_human_verification_required", lambda page: not armed)
        def fence():
            armed.append(True)
            if scenario == "owner_advanced":
                # Model the official site independently advancing after its human review.
                page.evaluate("(target) => setTimeout(() => location.assign(target), 60)", target)
            if scenario == "tampered_during_fence":
                page.get_by_text("Fixture outage", exact=True).evaluate("(x)=>x.textContent='Different claim'")
            return scenario != "stale_source"
        kwargs = dict(description="Fixture outage", building={"street_address":"123 TEST ST",
                      "borough":"BROOKLYN","full_address":"123 TEST ST, BROOKLYN"}, screenshots=tmp_path,
                      observed=datetime(2024,2,15,14,14,tzinfo=ZoneInfo("America/New_York")),
                      before_submit=fence, timeout_seconds=.45)
        if simulated_owner:
            def recheck():
                rechecked.append(True)
                return scenario == "owner_verified"
            kwargs.update(human_wait_seconds=3, confirm_armed=recheck)
        elif scenario == "owner_advanced":
            kwargs.update(human_wait_seconds=3, confirm_armed=lambda: pytest.fail("Worker attempted another submit"))
        if scenario in {"issued", "details_link", "delayed_enable", "owner_advanced", "owner_verified"}:
            receipt = portal._finish_modern(page, **kwargs)
            assert receipt.service_request_number == NUMBER
            assert Path(receipt.review_screenshot_path).is_file() and Path(receipt.confirmation_screenshot_path).is_file()
        else:
            expected = {"disabled":form_contract.PortalContractBlocked, "stale_source":portal.PortalSubmissionCancelled,
                        "human_challenge":portal.PortalHumanVerificationRequired}.get(scenario, portal.PortalSubmissionUncertain)
            with pytest.raises(expected):
                portal._finish_modern(page, **kwargs)
        assert len(armed) == (0 if scenario in {"disabled","human_challenge"} else 1)
        should_click = scenario in {"issued", "ambiguous", "old_receipt", "wrong_route", "details_link", "conflicting_link", "delayed_enable"}
        assert visits.count(BASE + target) == int(should_click or scenario in {"owner_advanced", "owner_verified"})
        if simulated_owner:
            assert rechecked == [True]
    finally:
        context.close()


@pytest.fixture
def report(client, monkeypatch):
    """Send a real source through classification and the ordinary filing planner."""
    from packages.incident.extractor import classify_and_upsert_incident
    monkeypatch.setenv("SOURCE_OBSERVATIONS_REQUIRED", "1")
    monkeypatch.setenv("PUBLIC_UPDATES_CHAT_NAMES", "Tenants,Building")
    def add(mid, ts, words="North lift is out.", chat="Tenants", unresolved=False):
        raw = RawMessage(message_id=mid, sender_hash=mid, chat_name=chat, text=words,
                         source="whatsapp_web", ts_epoch=ts,
                         ts_iso=datetime.fromtimestamp(ts, timezone.utc).isoformat())
        with get_session() as s:
            s.add(raw)
            s.flush()
            if unresolved:
                s.add(MessageDecision(message_id=mid, chosen_source="source_observation_pending",
                                      final_json='{"source_review_pending": true}', category="elevator"))
            else:
                classify_and_upsert_incident(s, raw, allow_filing_job=True)
            s.commit()
    return add


@pytest.mark.parametrize("previous", ["none", "cached", "releasable", "uncertain", "failed", "armed", "expired", "changed_form"])
def test_first_eligible_job_does_not_require_any_pilot(report, monkeypatch, previous):
    from test_portal_submission_lifecycle import _receipt
    now = int(datetime.now(timezone.utc).timestamp())
    ts = now - (90000 if previous == "expired" else 300)
    report("current", ts)
    obsolete = form_contract.RETIRED_APPROVAL_HOLDS[0]
    with get_session() as s:
        job = s.query(FilingJob).one()
        if previous in {"releasable", "armed", "expired", "changed_form"}:
            job.state, job.attempts, job.last_error = "blocked_portal", 1, obsolete
        if previous == "armed":
            job.notes = "final submit armed"
        if previous == "changed_form":
            job.last_error = form_contract.ADAPTER_REVISION + ": address_fields_changed"
        if previous in {"uncertain", "failed"}:
            job.state, job.attempts = ("submission_unknown", 1) if previous == "uncertain" else ("failed", 3)
        s.commit()
    if previous == "cached":
        form_contract.save({"state":"blocked", "form":form_contract.NEW_FORM,
                            "reason":"signed_in_review_and_city_receipt_unverified"})
    calls = []
    def submit(payload, *, before_submit, **kwargs):
        calls.append(payload["source_evidence"]["message_id"])
        assert before_submit() is True and not before_submit()
        return _receipt()
    monkeypatch.setattr(portal_worker, "submit_elevator_complaint", submit)
    portal_worker.run_portal_filing_once(verify_lookup=False)
    portal_worker.run_portal_filing_once(verify_lookup=False)
    completed = previous in {"none", "cached", "releasable"}
    assert calls == (["current"] if completed else [])
    with get_session() as s:
        job = s.query(FilingJob).one()
        assert (job.state == "submitted") == completed
        assert s.query(ServiceRequestCase).count() == int(completed)
        if completed:
            assert job.attempts == 1


@pytest.mark.parametrize("offset", [0, 240])
def test_later_unresolved_public_report_fences_click_until_new_current_outage(report, monkeypatch, offset):
    from test_portal_submission_lifecycle import _receipt
    start = int(datetime.now(timezone.utc).timestamp()) // 60 * 60 - 600
    report("outage", start + 29)
    calls = []
    def submit(payload, *, before_submit, **kwargs):
        source = payload["source_evidence"]["message_id"]
        calls.append(source)
        if source == "outage":
            # The old classifier could not decide whether both cars had recovered.
            report("unreviewed", start + offset, words="Both elevators currently appear functional.",
                   chat="Building", unresolved=True)
            assert not before_submit()
            raise portal.PortalSubmissionCancelled("New tenant evidence still needs review")
        assert before_submit()
        return _receipt()
    monkeypatch.setattr(portal_worker, "submit_elevator_complaint", submit)
    assert portal_worker.run_portal_filing_once(verify_lookup=False)["state"] == "pending"
    assert portal_worker.run_portal_filing_once(verify_lookup=False)["job"] is None
    with get_session() as s:
        job = s.query(FilingJob).one()
        assert job.attempts == 0 and "source hold" in job.last_error
        assert not s.query(ServiceRequestCase).count()
    report("fresh", start + 480)
    assert portal_worker.run_portal_filing_once(verify_lookup=False)["ok"]
    with get_session() as s:
        assert s.query(ServiceRequestCase).count() == 1
        assert calls == ["outage", "fresh"]


def test_exhausted_failure_remains_visible_after_its_incident_is_closed(report, monkeypatch):
    from packages.db import Incident
    from packages.nyc311.planner import ensure_filing_jobs
    report("old", int(datetime.now(timezone.utc).timestamp()) - 500)
    with get_session() as s:
        job = s.query(FilingJob).one()
        job.state, job.attempts, job.last_error = "failed", 3, "City form failed before submit"
        s.get(Incident, job.incident_id).status = "closed"
        s.commit()
        ensure_filing_jobs(s)
        s.commit()
    monkeypatch.setattr(portal_worker, "submit_elevator_complaint", lambda *a, **k: pytest.fail("exhausted job reopened"))
    assert portal_worker.run_portal_filing_once(verify_lookup=False)["job"] is None
    with get_session() as s:
        job = s.query(FilingJob).one()
        assert (job.state, job.attempts, job.last_error) == ("failed", 3, "City form failed before submit")
