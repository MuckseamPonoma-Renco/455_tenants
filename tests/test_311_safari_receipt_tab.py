"""Exercise only receipt capture in an existing NYC311 summary tab."""
import os
from pathlib import Path

import pytest
from playwright.sync_api import expect, sync_playwright


@pytest.mark.parametrize("scenario", ["late-city-number", "return-after-network-failure", "different-summary"])
def test_open_receipt_recovers_without_filing(client, monkeypatch, scenario):
    saved = scenario == "return-after-network-failure"
    origin = "https://fixture.invalid"
    number = "311-12345678"
    summary_id = "20dd55da-2222-4444-8888-123456789012"
    url = "https://portal.311.nyc.gov/sr-summary/?id=" + summary_id
    monkeypatch.setenv("PUBLIC_BASE_URL", origin)
    bundle = client.get("/phone-311/311-review.user.js").text
    config = """const gmState = {
      job: 1, attempt: 'tab', proof: 'fixture', reviewed: true, previous: ['311-00000001'],
      form: {expires: Date.now() / 1000 + 3600}
    };
    window.posts = [];
    window.reachable = false;
    const GM = {
      getTab: async () => ({tenant311Review: 'handle'}),
      getValue: async () => gmState,
      setValue: async () => {}, deleteValue: async () => {}, saveTab: async () => {},
      listValues: async () => {window.started = true; return [];},
      xmlHttpRequest: r => {
        window.posts.push([r.url, JSON.parse(r.data)]);
        if (window.reachable) r.onload({status: 200, responseText: '{}'});
        else r.onerror();
      }
    };"""
    if saved:
        config += f"gmState.receipt = {{number:'{number}', summary_id:'{summary_id}'}};"
    with sync_playwright() as pw:
        exe = Path(os.environ.get("TENANT_TEST_WEBKIT_EXECUTABLE", pw.webkit.executable_path))
        if not exe.is_file():
            pytest.skip("WebKit browser is unavailable")
        browser = pw.webkit.launch(executable_path=str(exe))
        try:
            page = browser.new_page()
            page.clock.install()
            page.route("**/*", lambda r: r.fulfill(content_type="text/html", body="<main>Loading</main>")
                       if r.request.url == url else r.abort())
            page.add_init_script(config + "\n" + bundle)
            page.goto(url)
            page.wait_for_function("window.started")
            if saved:
                for i, delay in enumerate((1000, 3000, 8000, 15000), 1):
                    assert page.evaluate("posts.length") == i
                    page.clock.fast_forward(delay + 1)
                assert page.evaluate("posts.length") == 5
            else:
                page.clock.fast_forward(65_000)
                page.evaluate("document.querySelector('main').textContent = 'Service Request Number: 311-00000001'")
                assert page.evaluate("posts.length") == 0
            page.evaluate("window.reachable = true")
            if scenario == "different-summary":
                page.evaluate("history.replaceState(null, '', '?id=bf2e471a-870d-4d8d-88a6-2b583c60d133')")
            if not saved:
                page.evaluate("(n) => document.querySelector('main').textContent = 'Service Request Number: ' + n", number)
            page.evaluate("document.dispatchEvent(new Event('visibilitychange'))")
            if scenario == "different-summary":
                assert page.evaluate("posts") == []
                return
            expect(page.locator("#tenant311-note")).to_contain_text("The Mac has the receipt", timeout=3000)
            page.evaluate("window.dispatchEvent(new Event('pageshow'))")
            posts = page.evaluate("posts")
            expected = [origin + "/operator/311/1/safari/receipt",
                        {"attempt": "tab", "number": number, "summary_id": summary_id}]
            assert posts == [expected] * (6 if saved else 1)
        finally:
            browser.close()
