"""Exercise owner gestures and real worker endpoints with an isolated, synthetic NYC311 tab."""

from datetime import datetime
from html import escape
import json
import os
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

import pytest
from playwright.sync_api import expect, sync_playwright

from packages.db import FilingJob, ServiceRequestCase, get_session
from packages.nyc311 import handoff_alerts, phone_browser, push_device, push_notices
from test_311_owner_handoff import (
    held,
)  # Shared real webhook, classification, queue and verification hold.

TENANT = "https://fixture.invalid"
CITY = "https://portal.311.nyc.gov"
SUMMARY = "/sr-summary/?id=20dd55da-2222-4444-8888-123456789012"
NUMBER = "311-12345678"


def test_city_router_opens_what_after_the_filing_tab_is_ready(client, monkeypatch):
    monkeypatch.setenv("PUBLIC_BASE_URL", TENANT)
    bundle = client.get("/phone-311/311-review.user.js").text
    # Model a tab already reserved by the phone. No city or worker network requests
    # are allowed. The assertion observes the first real form choice in what().
    init = """const GM = {
      getTab: async () => ({tenant311Review: "fixture-tab"}),
      getValue: async () => ({job: 1, form: {expires: Date.now() / 1000 + 300}}),
      listValues: async () => {window.helperStarted = true; return [];},
    };""" + bundle
    entry = CITY + "/servicerequest-create/"

    def serve_entry(route):
        if route.request.url == entry:
            route.fulfill(
                content_type="text/html", body="<a href='/SignOut'>Sign out</a><main></main>"
            )
        else:
            route.abort()

    with sync_playwright() as pw:
        executable = Path(
            os.environ.get("TENANT_TEST_WEBKIT_EXECUTABLE", pw.webkit.executable_path)
        )
        if not executable.is_file():
            pytest.skip("WebKit browser is unavailable")
        browser = pw.webkit.launch(executable_path=str(executable))
        try:
            page = browser.new_page(viewport={"width": 390, "height": 844})
            page.route("**/*", serve_entry)
            page.add_init_script(init)
            page.goto(entry)
            page.wait_for_function("window.helperStarted")
            # The city changes the route in the same document after DOMContentLoaded.
            page.evaluate("""() => {
              history.replaceState(null, "", "/servicerequest-create/What");
              document.querySelector("main").innerHTML = `
                <h1>Elevator or Escalator Not Working or Defective</h1>
                <button role="combobox" aria-owns="listbox-n311_additionaldetailsid">Details</button>
                <div id="listbox-n311_additionaldetailsid">
                  <button role="option">Bldg w/ Multiple Devices</button>
                </div>`;
              const option = document.querySelector("[role=option]");
              option.onclick = () => option.setAttribute("aria-selected", "true");
            }""")
            expect(page.get_by_role("option")).to_have_attribute(
                "aria-selected", "true", timeout=4000
            )
        finally:
            browser.close()


def notification_destination(page, worker, payload):
    # Exercise the delivered worker script. The OS display/window boundary is
    # intercepted, while its first-party receipt and tap POSTs use the actual API.
    return page.evaluate(
        """async payload=>{
      const handlers={};let data,opened;
      const self={location:window.location,addEventListener:(k,fn)=>{handlers[k]=fn;},
        clients:{matchAll:async()=>[],openWindow:async url=>{opened=url;}},
        registration:{showNotification:async (title,opts)=>{data=opts.data;}}};
      WORKER
      let done;const waitUntil=p=>{done=p;};
      handlers.push({data:{json:()=>payload},waitUntil});await done;
      handlers.notificationclick({notification:{data,close(){}},waitUntil});await done;
      return opened;
    }""".replace("WORKER", worker),
        payload,
    )


def test_receipt_entry_is_available_after_choosing_manual_filing(client, held):
    jid, auth, _ = held

    def serve_card(route):
        req = route.request
        url = urlsplit(req.url)
        if url.hostname != "fixture.invalid":
            route.abort()
            return
        response = client.request(req.method, url.path, headers=req.headers, content=req.post_data)
        route.fulfill(status=response.status_code, headers=dict(response.headers), body=response.content)

    with sync_playwright() as pw:
        if not Path(pw.chromium.executable_path).is_file():
            pytest.skip("Chromium browser is unavailable")
        browser = pw.chromium.launch()
        try:
            page = browser.new_page()
            page.route("**/*", serve_card)
            proof = auth["Authorization"].removeprefix("Bearer ")
            page.goto(f"{TENANT}/operator/311#{jid}.{proof}")
            expect(page.get_by_role("link", name="Open prefilled NYC311 form")).to_be_visible()
            expect(page.locator("#receipt")).to_be_hidden()
            page.get_by_text("File manually", exact=True).click()
            page.get_by_role("button", name="Switch to manual filing").click()
            expect(page.get_by_role("button", name="Verify and save receipt")).to_be_visible()
            expect(page.get_by_role("link", name="Open Safari to continue")).to_be_hidden()
        finally:
            browser.close()


def test_paired_card_resumes_in_a_new_tab_without_another_job_or_alert(client, held):
    from uuid import uuid4

    jid, auth, notices = held
    api = f"/operator/311/{jid}"
    old = str(uuid4())
    original = client.post(
        api + "/safari/start", headers=auth, json={"attempt": old, "resumable": True}
    ).json()
    device = "fixture-resume-owner-" + "z" * 25
    with push_device.edit("device") as data:
        data["browser"] = {
            "credential": push_device.digest(device),
            "subscription": {"endpoint": "fixture"},
            "safari_checked_at": 1,
        }
    bundle = client.get("/phone-311/311-review.user.js").text
    attempts, values, tab = [], {}, {}

    def route(req):
        url = urlsplit(req.request.url)
        if url.hostname == "fixture.invalid":
            response = client.request(
                req.request.method,
                url.path,
                headers=req.request.headers,
                content=req.request.post_data,
            )
            req.fulfill(
                status=response.status_code,
                headers=dict(response.headers),
                body=response.content,
            )
        elif url.hostname == "portal.311.nyc.gov" and url.path == "/article/":
            req.fulfill(
                content_type="text/html",
                body="<h1>City article in the replacement tab</h1>",
            )
        else:
            req.abort()

    def gm(method, args):
        if method == "getTab":
            return tab
        if method == "saveTab":
            tab.update(args[0])
            return True
        if method == "getValue":
            return values.get(args[0], args[1])
        if method == "setValue":
            values[args[0]] = args[1]
            return True
        if method == "deleteValue":
            values.pop(args[0], None)
            return True
        if method == "listValues":
            return list(values)
        opts = args[0]
        path = urlsplit(opts["url"]).path
        if path.endswith("/safari/start"):
            attempts.append(json.loads(opts["data"])["attempt"])
        response = client.request(
            opts["method"], path, headers=opts["headers"], content=opts.get("data")
        )
        return dict(
            status=response.status_code,
            responseText=response.text,
            finalUrl=opts["url"],
        )

    with sync_playwright() as pw:
        executable = Path(
            os.environ.get("TENANT_TEST_WEBKIT_EXECUTABLE", pw.webkit.executable_path)
        )
        if not executable.is_file():
            pytest.skip("WebKit browser is unavailable")
        browser = pw.webkit.launch(executable_path=str(executable))
        try:
            ctx = browser.new_context(
                viewport={"width": 390, "height": 844}, service_workers="block"
            )
            ctx.route("**/*", route)
            ctx.expose_function("localGM", gm)
            ctx.add_init_script(
                """if(location.origin===TENANT) {
              localStorage.setItem("311-alert-device",DEVICE);
              if(location.pathname==="/phone-311/start") {
                const GM={};
                for(const key of ["getTab","saveTab","getValue","setValue","deleteValue","listValues"])
                  GM[key]=(...a)=>localGM(key,a);
                GM.xmlHttpRequest=o=>localGM("request",[{method:o.method,url:o.url,headers:o.headers,data:o.data}]).then(o.onload,o.onerror);
                BUNDLE
              }
            }""".replace("TENANT", json.dumps(TENANT))
                .replace("DEVICE", json.dumps(device))
                .replace("BUNDLE", bundle)
            )
            page = ctx.new_page()
            page.goto(TENANT + "/operator/311")
            with ctx.expect_page() as opened:
                page.get_by_role("link", name="Resume prefilled form").click()
            expect(
                opened.value.get_by_text("City article in the replacement tab")
            ).to_be_visible(timeout=10000)
            assert len(set(attempts)) == 1 and attempts[0] != old
            assert any(v.get("form") == original for v in values.values())
            assert (
                client.post(
                    api + "/safari/review-ready", headers=auth, json={"attempt": old}
                ).status_code
                == 409
            )
            assert (
                client.post(
                    api + "/safari/before-review",
                    headers=auth,
                    json={"attempt": attempts[0]},
                ).status_code
                == 200
            )
            assert len(notices) == 1
            with get_session() as s:
                assert (
                    s.query(FilingJob).count() == 1
                    and s.query(ServiceRequestCase).count() == 0
                )
        finally:
            browser.close()


@pytest.mark.parametrize(
    "engine,advances,via_notification",
    [("chromium", False, False), ("webkit", True, True), ("webkit", False, False)],
)
def test_icon_to_human_city_review_and_verified_case(
    client, held, monkeypatch, engine, advances, via_notification
):
    jid, auth, _ = held
    real_view = client.get(f"/operator/311/{jid}", headers=auth).json()
    with get_session() as s:
        payload = json.loads(s.get(FilingJob, jid).payload_json)
    city_time = (
        datetime.fromisoformat(real_view["observed"].replace("Z", "+00:00"))
        .astimezone(ZoneInfo("America/New_York"))
        .strftime("%m/%d/%Y %I:%M %p")
    )
    signed = "<a href='/SignOut'>Sign out</a>"
    heading = "Elevator or Escalator Not Working or Defective"
    article = f"<h1>{heading}</h1>{signed}<a href='/servicerequest-create/Review'>Report an elevator or escalator that is not working or is defective.</a>"
    building = payload["building"]
    fields = {
        "Problem": "Elevator",
        "Problem Detail": "Not Working",
        "Additional Details": "Bldg w/ Multiple Devices",
        "Description": real_view["description"],
        "Address": building["street_address"].upper()
        + ", "
        + building["borough"].upper(),
        "Would you like to stay anonymous?": "Yes, I want to stay anonymous",
        "Date/Time Observed": city_time,
    }
    review = f"<h1>{heading}</h1>{signed}" + "".join(
        f"<section><label>{k}</label><br><span>{escape(v)}</span></section>"
        for k, v in fields.items()
    )
    same_document = engine == "webkit" and not advances
    finish = f"location.assign('{SUMMARY}')"
    if same_document:
        finish = (
            f"history.pushState(null,'','{SUMMARY}');"
            f"document.body.innerHTML='<h1>City confirmation</h1><p>Service Request Number: {NUMBER}</p>'"
        )
    done = finish if advances else "document.querySelector('#final').disabled=false"
    disabled = "" if engine == "webkit" and not advances else "disabled"
    review += f"""<button onclick="{done}">Complete fixture verification</button>
        <button id="final" {disabled} onclick="sessionStorage.setItem('owner-click',event.isTrusted);sessionStorage.setItem('final-clicks',Number(sessionStorage.getItem('final-clicks')||0)+1);{finish}">Complete and Submit</button>"""

    def official_lookup(*_, **__):
        now = datetime.now(ZoneInfo("America/New_York")).strftime("%m/%d/%Y, %I:%M %p")
        return SimpleNamespace(
            found=True,
            status="Open",
            service_request_number=NUMBER,
            page_text=f"SR Number\n{NUMBER}\nSR Status\nOpen\nDate Reported\n{now}\nProblem\nElevator\nSR Address\n{real_view['address']}",
        )

    monkeypatch.setattr(phone_browser, "lookup_service_request_status", official_lookup)
    sheet = []
    monkeypatch.setattr(
        "packages.worker_jobs._safe_sync_sheets", lambda: sheet.append(True)
    )
    device = "fixture-device-" + "a" * 30
    with push_device.edit("device") as data:
        data["private_key"] = "only the test transport reads this field"
        data["browser"] = {
            "credential": push_device.digest(device),
            "subscription": {"endpoint": "fixture"},
        }
    private = {"Authorization": "Bearer " + device}
    setup = client.get("/operator/311-push/safari-setup", headers=private).json()["url"]
    bundle = client.get("/phone-311/311-review.user.js").text
    values, tabs, visits = {}, {}, []
    setup_page_states = []
    filing_page_states = []
    run_at = next(
        line.split()[-1] for line in bundle.splitlines() if line.startswith("// @run-at ")
    )
    assert run_at in {"document-start", "document-end"}

    def gm(source, method, args):
        tab = source["page"]
        if method == "getTab":
            return tabs.get(tab, {})
        if method == "saveTab":
            tabs[tab] = args[0]
            return True
        if method == "setValue":
            values[args[0]] = args[1]
            return True
        if method == "deleteValue":
            values.pop(args[0], None)
            return True
        if method == "getValue":
            return values.get(args[0], args[1])
        if method == "listValues":
            return list(values)
        opts = args[0]
        url = urlsplit(opts["url"])
        assert opts["url"].startswith(TENANT + "/operator/")
        assert not url.path.endswith("/safari/submit-permission")
        if url.path == "/operator/311-push/safari-checked":
            setup_page_states.append(args[1])
        elif url.path.endswith("/safari/review-ready"):
            filing_page_states.append(args[1])
        res = client.request(
            opts["method"],
            url.path,
            headers=opts.get("headers"),
            content=opts.get("data"),
        )
        return dict(status=res.status_code, responseText=res.text, finalUrl=opts["url"])

    init = (
        """if(location.origin===TENANT_VALUE) localStorage.setItem('311-alert-device',DEVICE_VALUE);
    const scoped=location.origin===CITY_VALUE || (location.origin===TENANT_VALUE && location.pathname==='/phone-311/start');
    if(scoped && self===top) {
      const GM={};
      for(const method of ['getTab','saveTab','getValue','setValue','deleteValue','listValues']) GM[method]=(...args)=>phoneGM(method,args);
      GM.xmlHttpRequest=o=>phoneGM('request',[{method:o.method,url:o.url,headers:o.headers,data:o.data},document.readyState]).then(o.onload,o.onerror);
      const boot=()=>{BUNDLE_VALUE};
      if(START_EARLY || document.readyState!=='loading') boot();
      else document.addEventListener('DOMContentLoaded',boot,{once:true});
    }""".replace("TENANT_VALUE", json.dumps(TENANT))
        .replace("CITY_VALUE", json.dumps(CITY))
        .replace("DEVICE_VALUE", json.dumps(device))
        .replace("START_EARLY", json.dumps(run_at == "document-start"))
        .replace("BUNDLE_VALUE", bundle)
    )

    def route(request):
        url = urlsplit(request.request.url)
        if url.hostname == "fixture.invalid":
            res = client.request(
                request.request.method,
                url.path,
                headers=request.request.headers,
                content=request.request.post_data,
            )
            request.fulfill(
                status=res.status_code, headers=dict(res.headers), body=res.content
            )
        elif url.hostname == "portal.311.nyc.gov":
            assert request.request.method == "GET"
            if url.path == "/slow-setup-footer.js":
                # Leave the parser waiting after the signed-in heading is visible.
                # Navigating back to the tenant site cancels the request.
                return
            visits.append(url.path)
            page = {
                "/article/": article,
                "/servicerequest-create/Review": review,
                "/sr-summary/": f"<h1>City confirmation</h1><p>Service Request Number: {NUMBER}</p>",
            }.get(url.path)
            if visits == ["/article/"]:
                page += '<script src="/slow-setup-footer.js"></script>'
            if page:
                request.fulfill(body=page, content_type="text/html")
            else:
                request.abort()
        else:
            request.abort()

    with sync_playwright() as pw:
        kind = getattr(pw, engine)
        exe = (
            Path(os.environ.get("TENANT_TEST_WEBKIT_EXECUTABLE", kind.executable_path))
            if engine == "webkit"
            else Path(kind.executable_path)
        )
        if not exe.is_file():
            pytest.skip(engine + " browser is unavailable")
        browser = kind.launch(executable_path=str(exe), headless=True)
        try:
            context = browser.new_context(
                viewport={"width": 390, "height": 844},
                timezone_id="America/New_York",
                service_workers="block",
            )
            context.expose_binding("phoneGM", gm)
            context.add_init_script(init)
            context.route("**/*", route)
            page = context.new_page()
            page.goto(TENANT + setup)
            expect(page.locator("#helper-setup")).to_be_hidden()
            page.get_by_role("button", name="Check Safari on NYC311").click(
                timeout=7000, no_wait_after=True
            )
            expect(
                page.get_by_text("Safari ran the helper on both sites.", exact=False)
            ).to_be_visible()
            assert visits == ["/article/"]
            assert setup_page_states == ["loading"]
            assert client.get(
                "/operator/311-push/safari-setup", headers=private
            ).json()["checked_at"]
            assert client.get(f"/operator/311/{jid}", headers=auth).json()["can_open"]
            if via_notification:
                notices = []
                monkeypatch.setattr(
                    push_notices,
                    "deliver",
                    lambda payload: notices.append(payload["message"]) or "accepted",
                )
                worker = client.get("/operator/311-worker.js").text
                assert (
                    client.post("/operator/311-push/test", headers=private).json()[
                        "transport"
                    ]
                    == "accepted"
                )
                practice = notification_destination(page, worker, notices.pop())
                assert practice.startswith(TENANT + "/phone-311/start#checkgo.a.")
                page.goto(practice)
                expect(
                    page.get_by_text(
                        "Safari ran the helper on both sites.", exact=False
                    )
                ).to_be_visible()
                assert client.get(
                    "/operator/311-push/safari-setup", headers=private
                ).json()["notification_checked_at"]
                assert client.get(f"/operator/311/{jid}", headers=auth).json()[
                    "can_open"
                ]
                assert handoff_alerts.dispatch()["accepted"] == 1
                assert notices[0]["safari"] is True
                destination = notification_destination(page, worker, notices[0])
                assert destination.startswith(TENANT + "/phone-311/start#go.")
                assert client.get(f"/operator/311/{jid}", headers=auth).json()[
                    "can_open"
                ]
                page.goto(destination)
                city = page
            else:
                # The Home Screen browser can open the bridge without any Safari extension.
                app = context
                if engine == "webkit":
                    app = browser.new_context(service_workers="block")
                    app.route("**/*", route)
                    app.add_init_script("localStorage.setItem('311-alert-device'," + json.dumps(device) + ")")
                card = app.new_page()
                card.goto(TENANT + "/operator/311")
                expect(card.locator("#description")).to_have_text(real_view["description"])
                expect(card.locator("#address")).to_have_text(real_view["address"])
                link = card.get_by_role("link", name="Open prefilled NYC311 form")
                expect(link).to_have_attribute("data-tap-ready", "true", timeout=10000)
                with app.expect_page() as opened:
                    link.click()
                city = opened.value
                if app != context:
                    launch = city.get_by_role("link", name="Open this complaint in Safari")
                    expect(launch).to_be_visible()
                    destination = launch.get_attribute("href")
                    assert destination == city.url.replace("https://", "x-safari-https://", 1)
                    assert client.get(f"/operator/311/{jid}", headers=auth).json()["can_open"]
                    # Model the OS dispatch only. The separate Safari tab runs the actual helper.
                    page.goto(destination.replace("x-safari-https://", "https://", 1))
                    city = page
                    app.close()
            expect(
                city.get_by_text("Complete NYC311’s verification", exact=False)
            ).to_be_visible(timeout=15000)
            assert not any(path == "/sr-summary/" for path in visits)
            # Reopening 311 Alerts must show the prepared complaint, without offering to
            # start another city tab or asking the owner to transcribe a receipt.
            card = context.new_page()
            card.goto(TENANT + "/operator/311")
            expect(card.locator("#description")).to_have_text(real_view["description"])
            expect(card.locator("#status")).to_contain_text("Your form reached Review")
            recovery = card.get_by_text("Already have a NYC311 case number?", exact=True)
            expect(card.locator("#receipt")).to_be_hidden()
            recovery.click()
            expect(card.get_by_role("button", name="Verify and save receipt")).to_be_visible()
            expect(card.locator("#routes")).to_be_hidden()
            recovery.click()
            expect(card.locator("#receipt")).to_be_hidden()
            expect(card.locator("#safari-review")).to_be_hidden()
            # A second Safari tab can direct the owner back, but cannot reserve
            # another draft or open a second city form.
            existing_visits = list(visits)
            with context.expect_page() as returning:
                card.get_by_role("link", name="Open Safari to continue").click()
            other = returning.value
            expect(other.locator("#helper-state")).to_contain_text("choose your original NYC311 tab")
            expect(other.locator("#start-review")).to_be_hidden()
            assert visits == existing_visits
            other.close()
            city.bring_to_front()
            city.get_by_role("button", name="Complete fixture verification").click()
            if not advances:
                final = city.get_by_role("button", name="Complete and Submit")
                expect(final).to_be_enabled()
                if engine == "chromium":
                    description = city.locator("section").filter(
                        has=city.get_by_text("Description", exact=True)
                    ).locator("span")
                    description.evaluate("(el) => {el.textContent='Changed after review';}")
                    final.click()
                    expect(city.locator("#tenant311-note")).to_contain_text("different value for Description")
                    assert city.evaluate("sessionStorage.getItem('final-clicks')") is None
                    description.evaluate("(el,text) => {el.textContent=text;}", real_view["description"])
                final.click()
            expect(
                city.get_by_text("The Mac has the receipt", exact=False)
            ).to_be_visible(timeout=12000)
            assert city.evaluate(
                "Number(sessionStorage.getItem('final-clicks')||0)"
            ) == int(not advances)
            assert city.evaluate("sessionStorage.getItem('owner-click')") == (
                None if advances else "true"
            )
            assert visits.count("/sr-summary/") == int(not same_document)
            assert len(filing_page_states) == 1
            assert filing_page_states[0] in {"interactive", "complete"}
            assert not any("Bearer " in url for url in visits)
            assert not values or set(values) == {"last-setup-check"}
            card.bring_to_front()
            card.evaluate("document.dispatchEvent(new Event('visibilitychange'))")
            expect(card.locator("#status")).to_contain_text(NUMBER, timeout=5000)
            expect(card.locator("#receipt")).to_be_hidden()
            card.goto(TENANT + "/operator/311")
            expect(card.locator("#status")).to_contain_text(NUMBER)
        finally:
            browser.close()
    assert client.get(f"/operator/311/{jid}", headers=auth).json()["receipt"] == NUMBER
    latest = client.get("/operator/311-push/work", headers=private).json()
    assert latest["items"] == [] and latest["last_verified_case"] == NUMBER
    assert datetime.fromisoformat(latest["last_case_filed_at"]).tzinfo is not None
    with get_session() as s:
        assert s.query(ServiceRequestCase).count() == s.query(FilingJob).count() == 1
    assert sheet == [True]


def test_iphone_landing_without_extension_can_carry_the_selected_draft_to_safari(client, held):
    job, auth, notices = held
    proof = auth["Authorization"].split()[1]
    attempt = "8f7c2a8d-beac-4db3-a998-9f7bbffe98b1"
    assert client.post(f"/operator/311/{job}/safari/tap", headers=auth, json={"attempt": attempt}).is_success
    paths = []

    def serve(route):
        url = urlsplit(route.request.url)
        assert url.hostname == "fixture.invalid" and not url.query
        paths.append((route.request.method, url.path))
        response = client.get(url.path)
        route.fulfill(status=response.status_code, body=response.content, headers=dict(response.headers))

    with sync_playwright() as pw:
        executable = Path(os.environ.get("TENANT_TEST_WEBKIT_EXECUTABLE", pw.webkit.executable_path))
        if not executable.is_file():
            pytest.skip("WebKit browser is unavailable")
        browser = pw.webkit.launch(executable_path=str(executable))
        try:
            context = browser.new_context(is_mobile=True, has_touch=True, service_workers="block")
            context.route("**/*", serve)
            context.add_init_script("""Object.defineProperty(navigator, 'clipboard', {value: {
              writeText: async value => {window.copied = value;}
            }});""")
            page = context.new_page()
            entry = TENANT + "/phone-311/start"
            for fragment in (f"go.{job}.{proof}.{attempt}", f"move.{job}.{proof}.{attempt}", f"{job}.{proof}"):
                url = entry + "#" + fragment
                page.goto("about:blank")
                page.goto(url)
                link = page.get_by_role("link", name="Open this complaint in Safari")
                expect(link).to_be_visible()
                assert link.get_attribute("href") == url.replace("https://", "x-safari-https://", 1)
                page.get_by_role("button", name="Copy complaint link").click()
                assert page.evaluate("window.copied") == url
                page.locator("#helper-setup").evaluate("el => el.hidden = true")
                expect(link).to_be_hidden()
            for fragment in ("", "#https://elsewhere.invalid/", f"#move.{job}.{proof}.invalid"):
                page.goto("about:blank")
                page.goto(entry + fragment)
                expect(page.locator("#safari-handoff")).to_be_hidden()
            assert {method for method, path in paths} == {"GET"}
            assert all(path.startswith(("/phone-311/", "/operator/311.css")) for _, path in paths)
            assert client.get(f"/operator/311/{job}", headers=auth).json()["can_open"]
            assert len(notices) == 1
        finally:
            browser.close()


def test_returning_to_an_old_receipt_displays_the_newer_verified_case(client):
    # Model the Home Screen app being resumed on its earlier receipt after filing in Safari.
    with sync_playwright() as pw:
        exe = Path(os.environ.get("TENANT_TEST_WEBKIT_EXECUTABLE", pw.webkit.executable_path))
        if not exe.is_file():
            pytest.skip("WebKit browser is unavailable")
        browser = pw.webkit.launch(executable_path=str(exe))
        try:
            page = browser.new_page()
            page.add_init_script("localStorage.setItem('311-alert-device','paired-device')")
            def route(req):
                path = urlsplit(req.request.url).path
                if path == "/operator/311/120":
                    req.fulfill(json={"state":"submitted","receipt":"311-11111111",
                                      "receipt_observed":"2026-12-08T12:20:00Z"})
                elif path == "/operator/311-push/work":
                    req.fulfill(json={"items":[], "last_verified_case":"311-22222222",
                                      "last_case_filed_at":"2026-12-13T15:26:00Z"})
                elif path.startswith("/operator/311-push/"):
                    req.fulfill(json={})
                elif req.request.method == "GET" and urlsplit(req.request.url).hostname == "fixture.invalid":
                    res = client.get(path)
                    req.fulfill(status=res.status_code, headers=dict(res.headers), body=res.content)
                else:
                    req.abort()
            page.route("**/*", route)
            page.goto(TENANT + "/operator/311#120." + "a" * 64)
            expect(page.locator("#status")).to_contain_text("311-11111111")
            expect(page.locator("#status")).to_contain_text("Dec 8")
            page.evaluate("document.dispatchEvent(new Event('visibilitychange'))")
            expect(page.locator("#status")).to_contain_text("311-22222222")
            expect(page.locator("#status")).to_contain_text("Dec 13")
        finally:
            browser.close()
