from datetime import datetime, timedelta, timezone
import json
from pathlib import Path


import pytest
from playwright.sync_api import sync_playwright

from packages.nyc311 import form_contract as contract, filing_health, portal


@pytest.fixture(scope='module')
def chromium():
    with sync_playwright() as pw:
        if not Path(pw.chromium.executable_path).exists():
            pytest.skip("Chromium required for isolated UI contract tests")
        browser = pw.chromium.launch()
        yield browser
        browser.close()


@pytest.mark.parametrize('drift', [None, 'option', 'next', 'route'])
def test_supported_entry_controls_and_unknown_layout_gate(chromium, drift):
    article = """<button onclick="document.querySelector('a').hidden=false">Elevator or Escalator Not Working or Defective</button>
    <a hidden href='/servicerequest-create/What'>Report an elevator or escalator that is not working or is defective.</a>"""
    what = """<h1>Elevator or Escalator Not Working or Defective</h1>
    <div role='combobox' aria-owns='listbox-n311_additionaldetailsid'>Details</div>
    <ul id='listbox-n311_additionaldetailsid'><li role='option'><span>Bldg w/ Multiple Devices</span></li></ul>
    <div role='textbox' aria-label='Datepicker input'><input readonly></div>
    <textarea aria-label='Description *'></textarea><button>Next</button>"""
    if drift == 'option':
        what = what.replace('Bldg w/ Multiple Devices', 'Changed choice')
    if drift == 'next':
        what = what.replace('>Next<', '>Changed next<')
    if drift == 'route':
        article = article.replace('/What', '/unknown')
    page = chromium.new_page()
    visits = []
    def route(req):
        url = req.request.url
        visits.append((req.request.method, url))
        req.fulfill(body=article if 'article/' in url else what, content_type='text/html')
    page.route('**/*', route)
    try:
        if drift:
            with pytest.raises(contract.PortalContractBlocked):
                contract.open_entry(page)
        else:
            assert contract.open_entry(page) == contract.NEW_FORM
            assert portal._open_elevator_flow(page) == contract.NEW_FORM
        assert all(method == 'GET' and ('article/' in url or '/servicerequest-create/' in url) for method, url in visits)
    finally:
        page.close()


def test_unverified_or_old_outcome_receipt_never_implies_filing_ready(monkeypatch):
    assert filing_health.public_status()['state'] == 'unverified'
    path = filing_health._path()
    path.write_text(json.dumps({'updated_at':(datetime.now(timezone.utc)-timedelta(days=1)).isoformat()}))
    assert filing_health.public_status()['has_error']


def test_version_or_age_changes_invalidate_adapter_receipt(monkeypatch):
    contract.save({'state':'entry_verified','reason':'legacy_entry_present','form':contract.LEGACY_FORM})
    assert contract.current()['state'] == 'entry_verified'
    monkeypatch.setattr(contract,'ADAPTER_REVISION','other-version')
    assert contract.current()['state'] == 'unverified'


@pytest.mark.parametrize('tamper', [None, 'Address', 'Would you like to stay anonymous?', 'Description', 'Date/Time Observed', 'weather_answer', 'weather_date', 'weather_missing'])
def test_modern_review_compares_each_labeled_value_with_its_source(chromium, tamper):
    from packages.nyc311.elevator_v2 import verify_review
    from zoneinfo import ZoneInfo
    address = '123 QA FIXTURE STREET, BROOKLYN'
    description = 'Door does not close. Mentioned address: ' + address
    rows = {'Problem':'Elevator','Problem Detail':'Not Working','Additional Details':'Bldg w/ Multiple Devices',
            'Description':description,'Date/Time Observed':'02/15/2024 02:14 PM', 'Address':address,
            'Would you like to stay anonymous?':'Yes, I want to stay anonymous'}
    weather_question = "Is this report related to the severe weather on 02/14/2024?"
    if tamper != "weather_missing":
        question = weather_question.replace("02/14/2024", "02/13/2024") if tamper == "weather_date" else weather_question
        rows[question] = "Yes" if tamper == "weather_answer" else "No/Unknown"
    if tamper and not tamper.startswith("weather_"):
        rows[tamper] = 'Changed during review'
    html = ''.join(f'<section><label>{label}</label><br><span>{value}</span></section>' for label, value in rows.items())
    page = chromium.new_page()
    page.route('**/*', lambda route: route.fulfill(body=f'<h1>{contract.HEADING}</h1>{html}<button disabled>Complete and Submit</button>', content_type='text/html'))
    try:
        page.goto("https://portal.311.nyc.gov/servicerequest-create/review")
        kwargs = dict(description=description,full_address=address,
                      observed=datetime(2024,2,15,14,14,tzinfo=ZoneInfo('America/New_York')), weather_question=weather_question)
        if tamper:
            with pytest.raises((contract.PortalContractBlocked, ValueError)):
                verify_review(page, **kwargs)
        else:
            result = verify_review(page, **kwargs)
            assert result['review_fields_verified'] and not result['submit_control_enabled'] and not result['submitted']
    finally:
        page.close()


def test_signed_out_modern_flow_stops_before_transmitting_payload_or_arming(monkeypatch):
    from contextlib import contextmanager
    from types import SimpleNamespace
    import packages.nyc311.elevator_v2 as modern

    page = object()
    ctx = SimpleNamespace(new_page=lambda: page)
    browser = SimpleNamespace(new_context=lambda **kw: ctx, close=lambda: None)
    @contextmanager
    def playwright():
        yield SimpleNamespace(chromium=SimpleNamespace(launch=lambda **kw: browser))
    monkeypatch.setattr(portal, "sync_playwright", playwright)
    monkeypatch.setattr(portal, "_maybe_sign_in", lambda _: False)
    monkeypatch.setattr(portal, "_open_elevator_flow", lambda _: contract.NEW_FORM)
    monkeypatch.setattr(modern, "prepare_review", lambda *args, **kw: pytest.fail("real values must not be entered"))
    with pytest.raises(portal.PortalHumanVerificationRequired):
        portal.submit_elevator_complaint({"description":"Fixture"}, submit_live=True,
            before_submit=lambda: pytest.fail("no final click may be armed"))
    with pytest.raises(portal.PortalHumanVerificationRequired):
        portal.submit_elevator_complaint({"description":"Fixture"}, submit_live=False)


@pytest.mark.parametrize("layout", ["no_prompt", "dated_weather", "unknown_label", "yes_no", "extra_control", "source_review"])
def test_offline_weather_dropdown_follows_the_checked_entry_contract(chromium, monkeypatch, layout):
    from packages.nyc311 import elevator_v2

    question = "Is this report related to the severe weather on 02/14/2024?"
    def dropdown(field, label, options):
        # Render independently selectable controls using the City's Vue field IDs and label associations.
        choices = "".join(
            f'<li role="option" onclick="this.parentElement.previousElementSibling.querySelector(\'.multiselect__single\').textContent=this.innerText"><span>{choice}</span></li>'
            for choice in options
        )
        return (f'<label for="{field}">{label}</label>'
                f'<div role="combobox" aria-owns="listbox-{field}"><span class="multiselect__single">Select</span></div>'
                f'<ul id="listbox-{field}">{choices}</ul>')
    body = (f'<h1>{contract.HEADING}</h1>'
            '<div role="textbox" aria-label="Datepicker input"><input readonly></div>'
            '<textarea aria-label="Description"></textarea><button>Next</button>')
    if layout != "no_prompt":
        label = "Was this caused by lightning?" if layout == "unknown_label" else question
        answer = "No" if layout == "yes_no" else "No/Unknown"
        body += dropdown("n311_priority", label, ["Yes", answer])
    if layout == "extra_control":
        body += dropdown("other", "Unrecognized question", ["No/Unknown"])
    body += dropdown("n311_additionaldetailsid", "Additional Details", ["Bldg w/ Multiple Devices"])
    page = chromium.new_page()
    page.route("**/*", lambda route: route.fulfill(body=body, content_type="text/html"))
    monkeypatch.setattr(elevator_v2, "_select_observation_time", lambda *_: None)
    try:
        page.goto("https://portal.311.nyc.gov/servicerequest-create/what")
        def fill():
            return elevator_v2.prepare_what(page, "Fixture elevator outage", datetime.now(timezone.utc),
                                            weather_unknown_allowed=lambda: layout != "source_review")
        if layout in {"unknown_label", "yes_no", "extra_control"}:
            with pytest.raises(contract.PortalContractBlocked):
                contract.require_new_entry(page)
            with pytest.raises(contract.PortalContractBlocked):
                fill()
        elif layout == "source_review":
            assert contract.require_new_entry(page) == question
            with pytest.raises(contract.PortalContractBlocked, match="source_needs_weather_relationship_review"):
                fill()
            assert not page.locator("textarea").input_value()
        else:
            assert fill() == (question if layout == "dated_weather" else None)
            assert page.locator(contract.DETAILS_BOX + " .multiselect__single").inner_text() == "Bldg w/ Multiple Devices"
            if layout == "dated_weather":
                assert page.locator(contract.PRIORITY_BOX + " .multiselect__single").inner_text() == "No/Unknown"
    finally:
        page.close()


@pytest.mark.parametrize(("raw_text", "context", "same_hash", "allowed"), [
    ("North lift out.", False, True, True),
    ("North lift out after the storm.", False, True, False),
    ("Лифт не работает после шторма.", False, True, False),
    ("Basement call button still fails.", False, True, True),
    ("Doors reopen halfway at the fourth floor.", False, True, True),
    ("North lift out.", True, True, False),
    ("North lift out.", False, False, False),
])
def test_unknown_weather_uses_the_bound_whole_message(client, raw_text, context, same_hash, allowed):
    from packages.db import RawMessage, get_session
    from packages.incident.source_observation import source_hash
    from packages.nyc311.drafts import source_supports_unknown_weather

    with get_session() as session:
        session.add(RawMessage(message_id="weather-report", text=raw_text, sender_hash="test"))
        session.commit()
    payload = {"source_evidence": {"message_id": "weather-report", "source_sha256": source_hash(raw_text) if same_hash else "stale"},
               "incident": {"proof_refs": "weather-report,parent" if context else "weather-report"}}
    assert source_supports_unknown_weather(payload) == allowed
    assert not source_supports_unknown_weather({})



@pytest.mark.parametrize(("parent", "expected"), [
    ("The basement button is stuck again.", True),
    ("Did it stop after the heavy rain?", False),
])
def test_weather_answer_reads_the_actual_reply_context(client, parent, expected):
    from packages.db import RawMessage, get_session
    from packages.incident.source_observation import source_hash
    from packages.nyc311.drafts import source_supports_unknown_weather
    from packages.whatsapp.attachments import build_attachment_manifest

    reply = "Still failing."
    with get_session() as session:
        session.add_all([RawMessage(message_id="w1", text=parent, sender_hash="test"),
                         RawMessage(message_id="w2", text=reply, sender_hash="test")])
        session.commit()
    payload = {"source_evidence": {"message_id": "w2", "source_sha256": source_hash(reply)},
               "incident": {"proof_refs": "w2,w1"}, "description": "Basement button fails."}
    assert source_supports_unknown_weather(payload) == expected
    with get_session() as session:
        session.get(RawMessage, "w2").attachments = build_attachment_manifest(message_context={"reply_text": "Hurricane damage?"})
        session.commit()
    assert not source_supports_unknown_weather(payload)
