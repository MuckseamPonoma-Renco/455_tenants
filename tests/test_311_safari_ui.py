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
    done = (
        f"location.assign('{SUMMARY}')"
        if advances
        else "document.querySelector('#final').disabled=false"
    )
    review += f"""<button onclick="{done}">Complete fixture verification</button>
        <button id="final" disabled onclick="sessionStorage.setItem('final-clicks',Number(sessionStorage.getItem('final-clicks')||0)+1);location.assign('{SUMMARY}')">Complete and Submit</button>"""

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
                page.goto(TENANT + "/operator/311")
                link = page.get_by_role("link", name="Review in iPhone Safari")
                expect(link).to_have_attribute("data-tap-ready", "true", timeout=10000)
                with context.expect_page() as opened:
                    link.click()
                city = opened.value
            expect(
                city.get_by_text("Complete NYC311’s verification here.", exact=False)
            ).to_be_visible(timeout=15000)
            assert not any(path == "/sr-summary/" for path in visits)
            city.get_by_role("button", name="Complete fixture verification").click()
            expect(
                city.get_by_text("The Mac has the receipt", exact=False)
            ).to_be_visible(timeout=12000)
            assert city.evaluate(
                "Number(sessionStorage.getItem('final-clicks')||0)"
            ) == int(not advances)
            assert visits.count("/sr-summary/") == 1
            assert len(filing_page_states) == 1
            assert filing_page_states[0] in {"interactive", "complete"}
            assert not any("Bearer " in url for url in visits)
            assert not values or set(values) == {"last-setup-check"}
        finally:
            browser.close()
    assert client.get(f"/operator/311/{jid}", headers=auth).json()["receipt"] == NUMBER
    assert client.get("/operator/311-push/work", headers=private).json() == {
        "items": []
    }
    with get_session() as s:
        assert s.query(ServiceRequestCase).count() == s.query(FilingJob).count() == 1
    assert sheet == [True]
