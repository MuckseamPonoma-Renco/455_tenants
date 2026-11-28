"""Visible controls and source-bound Review for the modern elevator form."""
from calendar import month_abbr
from collections.abc import Callable
from datetime import datetime
import re
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

from playwright.sync_api import Page

from packages.nyc311.form_contract import (
    DETAILS_BOX, HEADING, PRIORITY_BOX, WEATHER_QUESTION, WEATHER_UNKNOWN, PortalContractBlocked, require_new_entry,
)

NY = ZoneInfo("America/New_York")


def _set_time_part(menu, part: str, target: int, modulus: int) -> None:
    display = menu.get_by_role("button", name=f"Open {part} overlay")
    value = int(display.inner_text()) % modulus
    forwards = (target - value) % modulus
    backwards = (value - target) % modulus
    direction = "Increment" if forwards <= backwards else "Decrement"
    adjust = menu.get_by_role("button", name=f"{direction} {part}")
    for _ in range(min(forwards, backwards)):
        adjust.click()
    if int(display.inner_text()) % modulus != target:
        raise PortalContractBlocked("date_control_unverified")


def _select_observation_time(page: Page, observed: datetime) -> None:
    if observed.tzinfo is None:
        raise ValueError("An offset-aware observation time is required")
    requested = observed.astimezone(ZoneInfo("America/New_York")).replace(second=0, microsecond=0)
    picker = page.get_by_role("textbox", name="Datepicker input").locator("input")
    picker.click()
    menu = page.get_by_role("dialog", name="Datepicker menu")
    month = menu.get_by_role("button", name="Open months overlay")
    year = menu.get_by_role("button", name="Open years overlay")
    for _ in range(13):
        shown = int(year.inner_text()) * 12 + list(month_abbr).index(month.inner_text())
        difference = requested.year * 12 + requested.month - shown
        if difference == 0:
            break
        menu.get_by_role("button", name="Previous month" if difference < 0 else "Next month").click()
    else:
        raise PortalContractBlocked("observation_month_outside_calendar")
    day = menu.get_by_role("gridcell", name=str(requested.day), exact=True).filter(
        has=page.locator(".dp__cell_inner:not(.dp__cell_offset)")
    )
    if day.count() != 1 or day.get_attribute("aria-disabled") == "true":
        raise PortalContractBlocked("observation_date_unavailable")
    day.click()
    menu.get_by_role("button", name="Open time picker").click()
    _set_time_part(menu, "hours", requested.hour % 12, 12)
    _set_time_part(menu, "minutes", requested.minute, 60)
    meridiem = menu.get_by_role("button", name="Switch AM/PM mode")
    if meridiem.inner_text().strip() != requested.strftime("%p"):
        meridiem.click()
    menu.get_by_text("Select", exact=True).click()
    actual = datetime.strptime(picker.input_value(), "%m/%d/%Y, %I:%M %p")
    if actual != requested.replace(tzinfo=None):
        raise PortalContractBlocked("observation_time_mismatch")


def prepare_what(page: Page, description: str, observed: datetime, *,
                 weather_unknown_allowed: Callable[[], bool] | None = None) -> str | None:
    """Enter What through the visible controls and verify the displayed values."""
    weather_question = require_new_entry(page)
    if weather_question and (weather_unknown_allowed is None or not weather_unknown_allowed()):
        raise PortalContractBlocked("source_needs_weather_relationship_review")
    if not description.strip() or len(description) > 2000:
        raise ValueError("Description is empty or exceeds the public form limit")
    details_box = page.locator(DETAILS_BOX)
    details_box.click()
    choice = "Bldg w/ Multiple Devices"
    page.locator("#listbox-n311_additionaldetailsid").get_by_role("option", name=choice, exact=True).click()
    if weather_question:
        priority = page.locator(PRIORITY_BOX)
        priority.click()
        page.locator("#listbox-n311_priority").get_by_role("option", name=WEATHER_UNKNOWN, exact=True).click()
        if priority.locator(".multiselect__single").inner_text() != WEATHER_UNKNOWN:
            raise PortalContractBlocked("weather_answer_mismatch")
    _select_observation_time(page, observed)
    details = page.get_by_role("textbox", name=re.compile("^Description"))
    details.fill(description)
    if details.input_value() != description or details_box.locator(".multiselect__single").inner_text() != choice:
        raise PortalContractBlocked("what_values_mismatch")
    return weather_question


def _require_step(page: Page, step: str) -> None:
    url = urlsplit(page.url)
    if (url.scheme, url.netloc, url.path.lower().rstrip("/")) != (
        "https", "portal.311.nyc.gov", "/servicerequest-create/" + step
    ):
        raise PortalContractBlocked(f"wrong_{step}_page")
    if not page.get_by_role("heading", name=HEADING, exact=True).is_visible():
        raise PortalContractBlocked("wrong_complaint_form")


def _next(page: Page, step: str, target: str) -> None:
    _require_step(page, step)
    page.get_by_role("button", name="Next", exact=True).click(timeout=5000)
    page.wait_for_url(re.compile(
        r"^https://portal[.]311[.]nyc[.]gov/servicerequest-create/"
        + target + r"/?(?:[?#].*)?$", re.I
    ), timeout=10000)
    _require_step(page, target)


def _sibling_value(page: Page, label: str, tag: str) -> str:
    field = page.locator("label:visible").filter(has_text=re.compile("^" + re.escape(label) + "$"))
    if field.count() != 1:
        raise PortalContractBlocked("field_label_unverified")
    value = field.locator(f"xpath=following-sibling::{tag}[1]")
    if value.count() != 1:
        raise PortalContractBlocked("field_value_unverified")
    return " ".join(value.inner_text().split())


def prepare_review(page: Page, *, description: str, observed: datetime, street: str, borough: str, zip_code: str,
                   weather_unknown_allowed: Callable[[], bool] | None = None) -> dict:
    if not street or not borough or not re.fullmatch(r"\d{5}", zip_code):
        raise ValueError("The exact street address, borough and ZIP are required")
    _require_step(page, "what")
    weather_question = prepare_what(page, description, observed, weather_unknown_allowed=weather_unknown_allowed)
    _next(page, "what", "where")
    street = street.upper()
    borough = borough.upper()
    full = f"{street}, {borough}"
    page.locator("#SelectAddressWhere").click(timeout=5000)
    box = page.locator("#address-search-box-input")
    box.press_sequentially(street)
    choice = page.locator(".vue-address-search-results-item").filter(
        has_text=re.compile("^" + re.escape(full) + "$", re.I)
    )
    choice.first.wait_for(state="visible", timeout=15000)
    if choice.count() != 1:
        raise PortalContractBlocked("ambiguous_address")
    choice.click()
    for label, wanted in (("Street Address",street), ("Borough",borough), ("Zip",zip_code)):
        if _sibling_value(page, label, "p").upper() != wanted:
            raise PortalContractBlocked("wrong_address_details")
    page.get_by_role("button", name="Select Address", exact=True).click()
    if page.locator("input.address-picker-input").input_value().upper() != full:
        raise PortalContractBlocked("wrong_selected_address")
    _next(page, "where", "who")
    anonymous_text = "Yes, I want to stay anonymous"
    anon = page.locator('input[type="radio"][name="n311_portalsubmitanonymous"][value="true"]')
    if anon.count() != 1 or anon.locator("..").inner_text().strip() != anonymous_text:
        raise PortalContractBlocked("anonymous_option_unverified")
    anon.check()
    if not anon.is_checked():
        raise PortalContractBlocked("anonymous_selection_unverified")
    _next(page, "who", "review")
    return verify_review(page, description=description, full_address=full, observed=observed, weather_question=weather_question)


def verify_review(page: Page, *, description: str, full_address: str, observed: datetime,
                  weather_question: str | None = None) -> dict:
    _require_step(page, "review")
    expected = {"Problem":"Elevator", "Problem Detail":"Not Working",
                "Additional Details":"Bldg w/ Multiple Devices", "Description":" ".join(description.split()),
                "Address": full_address, "Would you like to stay anonymous?":"Yes, I want to stay anonymous"}
    weather_labels = page.locator("label:visible").filter(has_text=WEATHER_QUESTION).all_inner_texts()
    if weather_labels != ([weather_question] if weather_question else []):
        raise PortalContractBlocked("weather_question_changed_on_review")
    if weather_question:
        expected[weather_question] = WEATHER_UNKNOWN
    for label, wanted in expected.items():
        if _sibling_value(page, label, "span") != wanted:
            raise PortalContractBlocked("review_fields_mismatch")
    read_time = datetime.strptime(_sibling_value(page, "Date/Time Observed", "span"), "%m/%d/%Y %I:%M %p")
    if read_time != observed.astimezone(NY).replace(tzinfo=None, second=0, microsecond=0):
        raise PortalContractBlocked("review_observed_time_mismatch")
    finish = page.get_by_role("button", name="Complete and Submit", exact=True)
    if finish.count() != 1 or not finish.is_visible():
        raise PortalContractBlocked("review_action_unverified")
    return {"weather_question": weather_question, "what_fields_verified": True, "address_verified": True, "anonymous_verified": True,
            "review_fields_verified": True, "submit_control_enabled": finish.is_enabled(),
            "submitted": False, "city_receipt_verified": False}



def summary_id(location):
    """The published city review component navigates to /sr-summary/?id=<issued UUID>."""
    from urllib.parse import parse_qs
    from uuid import UUID
    url = urlsplit(location)
    if (url.scheme, url.netloc, url.path.rstrip("/")) != ("https", "portal.311.nyc.gov", "/sr-summary"):
        return None
    ids = parse_qs(url.query).get("id", [])
    try:
        if len(ids) == 1 and UUID(ids[0]).int:
            return str(UUID(ids[0]))
    except ValueError:
        pass
    return None


def confirmation_receipt(page, previous_text):
    """Only a visible labeled SR on the city's newly reached summary is proof."""
    from urllib.parse import parse_qs, urljoin
    if not summary_id(page.url):
        return None
    # The city template varies with the issued SR. Access only visible labels
    # and the expressly labeled first-party details link on the summary page.
    number = r"311[- ]?([0-9]{8})\b"
    labeled = re.compile(r"\b(?:Service Request (?:Number|#)|SR (?:Number|#))\s*[:#-]?\s*" + number, re.I)
    confirmed = page.locator("body").inner_text(timeout=2500)
    candidates = {"311-" + n for n in labeled.findall(confirmed)}
    links = page.get_by_role("link", name=re.compile(r"^View Details(?: or Subscribe for Updates)?$", re.I))
    link_numbers = set()
    for link in links.all():
        if not link.is_visible():
            continue
        target = urlsplit(urljoin(page.url, link.get_attribute("href") or ""))
        if (target.scheme, target.netloc, target.path.rstrip("/")) == ("https", "portal.311.nyc.gov", "/sr-details"):
            linked = parse_qs(target.query).get("srnum", [])
            if len(linked) == 1 and re.fullmatch(r"311-\d{8}", linked[0]):
                link_numbers.add(linked[0])
    numbers = candidates | link_numbers
    if len(numbers) != 1:
        return None
    receipt = numbers.pop()
    if receipt[4:] in previous_text.replace(" ", "").replace("-", ""):
        return None
    return receipt, confirmed
