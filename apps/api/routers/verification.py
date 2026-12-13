"""A private, expiring job link. Opening a text or preview never files or claims a job."""

import os
from pathlib import Path
import re
import shlex
import subprocess
import sys
import tempfile
import time
from fastapi import APIRouter, Header, HTTPException
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from packages.db import ServiceRequestCase, get_session
from packages.nyc311 import handoff, phone_browser
from packages.nyc311.planner import _payload_sha256, try_filing_lock
from packages.nyc311.portal import lookup_service_request_status
from packages.nyc311.tracker import (
    apply_portal_lookup_status,
    create_case_from_filing_job,
    normalize_sr_number,
)

router = APIRouter()
ROOT = Path(__file__).resolve().parents[3]
HEADERS = {
    "Cache-Control": "no-store",
    "Referrer-Policy": "no-referrer",
    "X-Frame-Options": "DENY",
    "X-Content-Type-Options": "nosniff",
    "Content-Security-Policy": "default-src 'none'; script-src 'self'; worker-src 'self'; connect-src 'self'; style-src 'self'; "
    "manifest-src 'self'; img-src 'self'; base-uri 'none'; frame-ancestors 'none'",
}


@router.get("/311")
def card():
    return FileResponse(
        ROOT / "apps/api/static/311.html", media_type="text/html", headers=HEADERS
    )


@router.get("/311.js")
def script():
    return FileResponse(
        ROOT / "apps/api/static/311.js",
        media_type="application/javascript",
        headers=HEADERS,
    )


@router.get("/311.css")
def style():
    return FileResponse(
        ROOT / "apps/api/static/311.css", media_type="text/css", headers=HEADERS
    )


def access(session, job_id, authorization, *, lock=False):
    match = re.fullmatch(r"Bearer ([0-9a-f]{64})", authorization or "")
    try:
        if match:
            return handoff.owned_job(session, job_id, match[1], lock=lock)
    except ValueError:
        pass
    raise HTTPException(403, "Invalid verification link", headers=HEADERS)


@router.get("/311/{job_id}")
def status(job_id: int, authorization: str | None = Header(default=None)):
    with get_session() as s:
        job = access(s, job_id, authorization)
        try:
            return JSONResponse(handoff.view(s, job, time.time()), headers=HEADERS)
        except ValueError as exc:
            raise HTTPException(410, str(exc), headers=HEADERS) from None


def open_mac(job_id, revision):
    location = handoff.directory() / "launchers"
    location.mkdir(mode=0o700, parents=True, exist_ok=True)
    command = location / f"Review 311 job {job_id}.command"
    args = [
        sys.executable,
        str(ROOT / "scripts/open_311_review.py"),
        str(job_id),
        revision,
    ]
    with tempfile.NamedTemporaryFile("w", dir=location, delete=False) as f:
        f.write("#!/bin/sh\nexec " + shlex.join(args) + "\n")
        os.fchmod(f.fileno(), 0o700)
    os.replace(f.name, command)
    subprocess.run(
        ["/usr/bin/open", "-b", "com.apple.Terminal", str(command)],
        check=True,
        timeout=10,
        capture_output=True,
    )


@router.post("/311/{job_id}/open")
def open_review(job_id: int, authorization: str | None = Header(default=None)):
    with get_session() as s:
        job = access(s, job_id, authorization)
        if handoff.owner_history.is_history(job):
            raise HTTPException(
                409,
                "Open this owner-requested historical report on the phone.",
                headers=HEADERS,
            )
        try:
            handoff.actionable(s, job, time.time())
        except ValueError as exc:
            raise HTTPException(409, str(exc), headers=HEADERS) from None
        revision = _payload_sha256(job)
    try:
        open_mac(job_id, revision)
    except (OSError, subprocess.SubprocessError):
        raise HTTPException(
            503,
            "The Mac could not open its verification window. The job is still held.",
            headers=HEADERS,
        ) from None
    return JSONResponse({"state": "launch_requested"}, headers=HEADERS)


@router.post("/311/{job_id}/phone")
def choose_phone(job_id: int, authorization: str | None = Header(default=None)):
    with get_session() as s:
        job = access(s, job_id, authorization, lock=True)
        try:
            handoff.reserve_for_phone(s, job, time.time())
        except ValueError as exc:
            raise HTTPException(409, str(exc), headers=HEADERS) from None
        s.commit()
        return JSONResponse(handoff.view(s, job, time.time()), headers=HEADERS)


class OwnerReceipt(BaseModel):
    number: str
    issued_to_me_for_this_report: bool


@router.post("/311/{job_id}/receipt")
def receive(
    job_id: int, receipt: OwnerReceipt, authorization: str | None = Header(default=None)
):
    if not receipt.issued_to_me_for_this_report or not re.fullmatch(
        r"(?:311[- ]?)?\d{8}", receipt.number.strip()
    ):
        raise HTTPException(
            400,
            "Enter the number the city issued for this particular report.",
            headers=HEADERS,
        )
    number = normalize_sr_number(receipt.number)
    with get_session() as s:
        job = access(s, job_id, authorization)
        try:
            view = handoff.view(s, job, time.time())
        except ValueError as exc:
            raise HTTPException(410, str(exc), headers=HEADERS) from None
        if view.get("receipt") == number:
            return JSONResponse(view, headers=HEADERS)
        if not view.get("owner_filing"):
            raise HTTPException(409, "No matching phone handoff.", headers=HEADERS)
    try:
        lookup = lookup_service_request_status(number, timeout_seconds=18)
    except Exception:
        raise HTTPException(
            503,
            "City lookup is unavailable. Keep your number and retry the receipt check.",
            headers=HEADERS,
        ) from None
    with get_session() as s:
        job = access(s, job_id, authorization, lock=True)
        if not try_filing_lock(s):
            raise HTTPException(
                409, "Filing is busy. Refresh the receipt status.", headers=HEADERS
            )
        existing = s.scalar(
            select(ServiceRequestCase).where(
                ServiceRequestCase.service_request_number == number
            )
        )
        if existing and existing.filing_job_id == job_id and job.state == "submitted":
            return JSONResponse(handoff.view(s, job, time.time()), headers=HEADERS)
        pending = phone_browser.tag(job, "Safari city receipt")
        if pending and pending.partition("/")[0] != number:
            raise HTTPException(409, "Safari already returned a different city receipt for this complaint.", headers=HEADERS)
        reported = handoff.match_owner_receipt(job, number, lookup, time.time())
        if (
            not reported
            or existing
            or s.scalar(
                select(ServiceRequestCase.id).where(
                    ServiceRequestCase.filing_job_id == job_id
                )
            )
        ):
            raise HTTPException(
                409,
                "The city receipt could not be matched to this job. Keep your number for reconciliation.",
                headers=HEADERS,
            )
        case = create_case_from_filing_job(s, job=job, sr_number=number)
        if not apply_portal_lookup_status(case, lookup):
            s.rollback()
            raise HTTPException(
                409,
                "The city lookup has no verified status and matching receipt yet.",
                headers=HEADERS,
            )
        case.submitted_at = reported
        case.source = "owner_phone_receipt"
        job.last_error = None
        try:
            s.commit()
        except IntegrityError:
            s.rollback()
            raise HTTPException(
                409,
                "A receipt was recorded concurrently. Refresh the status.",
                headers=HEADERS,
            ) from None
    from apps.api.routers.mobile import _schedule_sheet_refresh

    _schedule_sheet_refresh()
    return JSONResponse({"state": "submitted", "receipt": number}, headers=HEADERS)
