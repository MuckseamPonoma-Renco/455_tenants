"""Open the official city form on the owner's iPhone and verify its returned receipt."""

import json
import os
import re
import time
from urllib.parse import urlsplit
from uuid import UUID

from fastapi import APIRouter, BackgroundTasks, Header, HTTPException
from fastapi.responses import FileResponse, JSONResponse, Response
from pydantic import BaseModel, Field, UUID4

from apps.api.routers.verification import HEADERS, ROOT, access
from packages.db import get_session
from packages.nyc311 import phone_browser, push_device

router = APIRouter()
STATIC = ROOT / "apps/api/static/safari"


@router.get("/phone-311/start")
def start_page():
    return FileResponse(STATIC / "start.html", media_type="text/html", headers=HEADERS)


@router.get("/phone-311/launch.js")
def launch_script():
    return FileResponse(STATIC / "launch.js", media_type="application/javascript", headers=HEADERS)


@router.get("/phone-311/311-review.user.js")
def helper_script():
    origin = urlsplit(os.environ.get("PUBLIC_BASE_URL", ""))
    if origin.scheme != "https" or not re.fullmatch(r"[A-Za-z0-9.-]+", origin.netloc):
        raise HTTPException(
            503, "The phone filing origin is unavailable.", headers=HEADERS
        )
    site = "https://" + origin.netloc
    header = (STATIC / "header.js").read_text().replace("TENANT_ORIGIN", site)
    modules = "\n".join(
        (STATIC / (name + ".js")).read_text()
        for name in ("controls", "form", "session")
    )
    script = (
        header
        + "\n(async () => {\n'use strict';\nconst TENANT = "
        + json.dumps(site)
        + ";\n"
        + modules
        + "\n})();\n"
    )
    return Response(script, media_type="application/javascript", headers=HEADERS)


class PhoneTab(BaseModel):
    attempt: UUID4


class StartTab(PhoneTab):
    tap: UUID4 | None = None
    resumable: bool = False
    resume: bool = False


class ResumeTab(PhoneTab):
    revision: str = Field(pattern=r"^[0-9a-f]{64}$")


class CitySummary(PhoneTab):
    number: str = Field(pattern=r"^311-\d{8}$")
    summary_id: UUID


def change(job_id, authorization, action):
    with get_session() as session:
        job = access(session, job_id, authorization, lock=True)
        try:
            result = action(session, job)
        except ValueError as exc:
            raise HTTPException(409, str(exc), headers=HEADERS) from None
        session.commit()
    return result


@router.post("/operator/311/{job_id}/safari/start")
def begin(job_id: int, tab: StartTab, authorization: str | None = Header(default=None)):
    def start(session, job):
        now = time.time()
        if tab.resume and not phone_browser.take_pre_review_tab(session, job, str(tab.attempt), now):
            raise HTTPException(425, "Waiting for your paired phone to move this draft.", headers=HEADERS)
        if (
            tab.tap
            and not phone_browser.in_this_tab(job, str(tab.attempt))
            and not phone_browser.tap_is_current(job, str(tab.tap), now)
        ):
            raise HTTPException(
                425,
                "The owner’s tap has not reached the Mac or its link has expired.",
                headers=HEADERS,
            )
        return phone_browser.begin(session, job, str(tab.attempt), now, resumable=tab.resumable)

    result = change(job_id, authorization, start)
    return JSONResponse(result, headers=HEADERS)


@router.post("/operator/311/{job_id}/safari/resume")
def resume(
    job_id: int,
    tab: ResumeTab,
    authorization: str | None = Header(default=None),
    x_311_device: str | None = Header(default=None, alias="X-311-Device"),
):
    try:
        push_device.authorize_device(x_311_device or "")
    except PermissionError:
        raise HTTPException(
            403, "Open the paired 311 Alerts app to move this draft.", headers=HEADERS
        ) from None
    change(
        job_id,
        authorization,
        lambda s, j: phone_browser.authorize_pre_review_move(
            s, j, str(tab.attempt), tab.revision, time.time()
        ),
    )
    return JSONResponse({"reserved": True}, headers=HEADERS)


@router.post("/operator/311/{job_id}/safari/before-review")
def before_review(
    job_id: int, tab: PhoneTab, authorization: str | None = Header(default=None)
):
    change(
        job_id,
        authorization,
        lambda s, j: phone_browser.entering_review(s, j, str(tab.attempt), time.time()),
    )
    return JSONResponse({"current": True}, headers=HEADERS)


@router.post("/operator/311/{job_id}/safari/tap")
def register_tap(
    job_id: int, tab: PhoneTab, authorization: str | None = Header(default=None)
):
    change(
        job_id,
        authorization,
        lambda s, j: phone_browser.register_tap(s, j, str(tab.attempt), time.time()),
    )
    return JSONResponse({"tap_received": True}, headers=HEADERS)


@router.post("/operator/311/{job_id}/safari/submit-permission")
def authorize_submit(
    job_id: int, tab: PhoneTab, authorization: str | None = Header(default=None)
):
    change(
        job_id,
        authorization,
        lambda s, j: phone_browser.permit_one_click(
            s, j, str(tab.attempt), time.time()
        ),
    )
    return JSONResponse({"granted": True}, headers=HEADERS)


@router.post("/operator/311/{job_id}/safari/review-ready")
def check_review(
    job_id: int, tab: PhoneTab, authorization: str | None = Header(default=None)
):
    def ready(session, job):
        attempt = str(tab.attempt)
        phone_browser.current(session, job, attempt, time.time())
        if phone_browser.tag(job, "Safari review ready") != attempt:
            phone_browser.remember(job, "Safari review ready", attempt)

    change(job_id, authorization, ready)
    return JSONResponse({"current": True}, headers=HEADERS)


@router.post("/operator/311/{job_id}/safari/receipt")
def receive_summary(
    job_id: int,
    receipt: CitySummary,
    background: BackgroundTasks,
    authorization: str | None = Header(default=None),
):
    if not receipt.summary_id.int:
        raise HTTPException(400, "Missing city summary identifier", headers=HEADERS)
    state = change(
        job_id,
        authorization,
        lambda s, j: phone_browser.accept_summary(
            s,
            j,
            str(receipt.attempt),
            receipt.number,
            str(receipt.summary_id),
            time.time(),
        ),
    )
    if state == "verifying_receipt":
        background.add_task(phone_browser.reconcile, job_id)
    return JSONResponse({"state": state, "number": receipt.number}, headers=HEADERS)
