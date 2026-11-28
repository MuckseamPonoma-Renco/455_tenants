"""Versioned, non-submitting check of the elevator complaint entry page."""
from __future__ import annotations

from datetime import datetime, timezone
import os
from pathlib import Path
import re
from urllib.parse import urlsplit

from playwright.sync_api import Page, sync_playwright

from packages.automation_status import read_automation_status, write_automation_status

ADAPTER_REVISION = "dob-elevator-20261127.1"
DETAILS_BOX = '[role="combobox"][aria-owns="listbox-n311_additionaldetailsid"]'
PRIORITY_BOX = '[role="combobox"][aria-owns="listbox-n311_priority"]'
WEATHER_QUESTION = re.compile(r"^Is this report related to the severe weather on (\d{1,2}/\d{1,2}/\d{4})\?$")
WEATHER_UNKNOWN = "No/Unknown"
ARTICLE = "https://portal.311.nyc.gov/article/?kanumber=KA-02015"
HEADING = "Elevator or Escalator Not Working or Defective"
REPORT_ACTION = "Report an elevator or escalator that is not working or is defective."
NEW_PATH = "/servicerequest-create/what"
NEW_FORM = "service_request_create"
LEGACY_FORM = "legacy_web_form"
MAX_PROBE_AGE_SECONDS = 3600
RETIRED_APPROVAL_HOLDS = tuple(
    f"dob-elevator-20261124.{version}: signed_in_review_and_city_receipt_unverified"
    for version in (1, 2)
)


class PortalContractBlocked(RuntimeError):
    """A deterministic layout issue discovered before opening a complaint draft."""
    def __init__(self, reason: str):
        self.reason = reason
        super().__init__(f"{ADAPTER_REVISION}: {reason}")


def _path() -> Path:
    return Path(os.environ.get("NYC311_FORM_HEALTH_PATH") or
                Path.home() / ".local/state/tenant-issue-os/nyc311-form.json")


def _on_portal(page: Page) -> bool:
    url = urlsplit(page.url)
    return url.scheme == "https" and url.netloc.lower() == "portal.311.nyc.gov"


def open_entry(page: Page) -> str:
    page.goto(ARTICLE, wait_until="domcontentloaded", timeout=45000)
    action = page.get_by_text(REPORT_ACTION, exact=True)
    if not _on_portal(page):
        raise PortalContractBlocked("article_origin_changed")
    if not action.is_visible():
        toggle = page.get_by_role("button", name=HEADING, exact=True)
        if toggle.count() != 1:
            raise PortalContractBlocked("article_action_changed")
        toggle.click(timeout=10000)
    if action.count() != 1 or not action.is_visible():
        raise PortalContractBlocked("article_action_changed")
    action.click(timeout=10000)
    # The article first redirects through /servicerequest-create/ and the Vue
    # app subsequently changes its path to /What. Wait for the DOM it owns.
    entry = page.locator('[aria-owns="listbox-n311_additionaldetailsid"], #n311_additionaldetailsid_select')
    try:
        entry.first.wait_for(state="visible", timeout=20000)
    except Exception as exc:
        raise PortalContractBlocked("entry_controls_unverified") from exc
    if not _on_portal(page):
        raise PortalContractBlocked("form_origin_changed")
    if urlsplit(page.url).path.lower().rstrip("/") == NEW_PATH:
        require_new_entry(page)
        return NEW_FORM
    if page.locator("#n311_additionaldetailsid_select").count() == 1 and page.locator("#NextButton").count() == 1:
        return LEGACY_FORM
    raise PortalContractBlocked("unrecognized_form")


def require_new_entry(page: Page) -> str | None:
    required = (
        page.get_by_role("heading", name=HEADING, exact=True),
        page.locator(DETAILS_BOX),
        page.get_by_role("textbox", name="Datepicker input").locator("input[readonly]"),
        page.get_by_role("textbox", name=re.compile("^Description")),
        page.get_by_role("button", name="Next", exact=True),
    )
    if not _on_portal(page) or any(control.count() != 1 or not control.is_visible() for control in required):
        raise PortalContractBlocked("new_entry_controls_changed")
    # Options are present in the public DOM even when the list is collapsed.
    if page.locator('#listbox-n311_additionaldetailsid [role=option]').get_by_text(
        'Bldg w/ Multiple Devices', exact=True
    ).count() != 1:
        raise PortalContractBlocked("additional_details_choice_changed")

    priority = page.locator(PRIORITY_BOX + ":visible")
    if priority.count() > 1 or page.get_by_role("combobox").count() != 1 + priority.count():
        raise PortalContractBlocked("unrecognized_what_dropdown")
    if not priority.count():
        return None
    label = page.locator('label[for="n311_priority"]:visible')
    question = label.inner_text().strip() if label.count() == 1 else ""
    match = WEATHER_QUESTION.fullmatch(question)
    options = page.locator("#listbox-n311_priority [role=option]")
    if not match or any(options.get_by_text(value, exact=True).count() != 1 for value in ("Yes", WEATHER_UNKNOWN)):
        raise PortalContractBlocked("unrecognized_priority_question_or_choices")
    try:
        datetime.strptime(match.group(1), "%m/%d/%Y")
    except ValueError as exc:
        raise PortalContractBlocked("unrecognized_weather_date") from exc
    return question


def probe() -> dict:
    """Inspect only a public empty form. Never fill it, click Next or sign in."""
    try:
        with sync_playwright() as playwright:
            browser = playwright.chromium.launch(headless=True)
            try:
                page = browser.new_page()
                family = open_entry(page)
            finally:
                browser.close()
    except PortalContractBlocked as exc:
        return {"state": "blocked", "reason": exc.reason, "form": "unknown"}
    except Exception:
        return {"state": "unavailable", "reason": "entry_probe_unavailable", "form": "unknown"}
    if family == NEW_FORM:
        return {"state": "entry_verified", "reason": "modern_entry_present", "form": family}
    return {"state": "entry_verified", "reason": "legacy_entry_present", "form": family}


def save(result: dict) -> dict:
    return write_automation_status(_path(), revision=ADAPTER_REVISION, **result)


def current() -> dict:
    receipt = read_automation_status(_path()) or {}
    try:
        age = (datetime.now(timezone.utc) - datetime.fromisoformat(receipt["updated_at"])).total_seconds()
    except (KeyError, TypeError, ValueError):
        age = -1
    if receipt.get("revision") != ADAPTER_REVISION or not 0 <= age < MAX_PROBE_AGE_SECONDS:
        return {"state": "unverified", "revision": ADAPTER_REVISION}
    return {field: receipt.get(field) for field in ("state", "reason", "form", "revision", "updated_at")}


def refresh_if_due() -> dict:
    status = current()
    if status["state"] == "unverified":
        status = save(probe())
    return status
