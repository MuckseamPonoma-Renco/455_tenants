"""Render the official UI in a scratch browser, then isolate all data traffic."""
from datetime import datetime, timedelta
from urllib.parse import urlsplit

from packages.nyc311 import elevator_v2, form_contract


def run() -> dict:
    from playwright.sync_api import sync_playwright

    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        try:
            context = browser.new_context(service_workers="block", timezone_id="America/New_York")
            context.route_web_socket("**/*", lambda socket: socket.close())
            page = context.new_page()
            if form_contract.open_entry(page) != form_contract.NEW_FORM:
                raise form_contract.PortalContractBlocked("rehearsal_requires_service_request_create")
            assets = {}
            for view in ("where", "who", "review"):
                # These lazy-loaded components are named in the public app.js manifest.
                url = f"https://portal.311.nyc.gov/servicerequest-create/js/{view}.js"
                script = context.request.get(url, max_redirects=0, timeout=10000)
                if not script.ok or not script.body().startswith(b'(window["webpackJsonp"]'):
                    raise form_contract.PortalContractBlocked("static_view_unverified")
                assets[url] = script.body()
            def isolate(route):
                url = urlsplit(route.request.url)
                if route.request.method == "GET" and route.request.url in assets:
                    route.fulfill(body=assets[route.request.url], content_type="text/javascript")
                elif (url.scheme, url.netloc, url.path, route.request.method) == (
                    "https", "api.nyc.gov", "/geoclient/v2/search.json", "GET"
                ):
                    # Answer the UI's normal lookup locally. No requests or
                    # fixture values are ever sent to the city/geocoder.
                    route.fulfill(json={"status":"OK","results":[{"request":"address","response":{
                        "geosupportReturnCode":"00","firstBoroughName":"BROOKLYN", "latitude":"40.1",
                        "longitude":"-73.1", "houseNumber":"123", "firstStreetNameNormalized":"QA FIXTURE STREET",
                        "zipCode":"11218", "uspsPreferredCityName":"BROOKLYN", "buildingIdentificationNumber":"0000000",
                        "bbl":"0000000000", "bblBoroughCode":"3"
                    }}]}, headers={"Access-Control-Allow-Origin":"*", "Access-Control-Allow-Headers":"*"})
                else:
                    route.abort()
            context.route("**/*", isolate)
            context.set_offline(True)
            results = elevator_v2.prepare_review(
                page, description="Synthetic local form rehearsal", street="123 QA FIXTURE STREET",
                borough="BROOKLYN", zip_code="11218",
                weather_unknown_allowed=lambda: True,  # The synthetic scenario has no attributed cause.
                observed=datetime.now(elevator_v2.NY)-timedelta(days=1, minutes=17)
            )
            return {**results, "form":form_contract.NEW_FORM, "revision":form_contract.ADAPTER_REVISION,
                    "offline_rehearsal":True}
        finally:
            browser.close()
