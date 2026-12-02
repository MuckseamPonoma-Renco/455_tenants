"""Owner enrollment and display acknowledgements for 311 notices."""

import re
import time
from typing import Literal

from fastapi import APIRouter, Header, HTTPException
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel, Field

from apps.api.routers.verification import HEADERS, ROOT
from packages.nyc311 import push_device, push_notices

router = APIRouter()
STATIC = ROOT / "apps/api/static"


@router.get("/311-alerts.webmanifest")
def manifest():
    return FileResponse(
        STATIC / "311.webmanifest",
        media_type="application/manifest+json",
        headers=HEADERS,
    )


@router.get("/311-alerts.png")
def icon():
    return FileResponse(STATIC / "311.png", media_type="image/png", headers=HEADERS)


@router.get("/311-worker.js")
def worker():
    return FileResponse(
        STATIC / "311-worker.js", media_type="application/javascript", headers=HEADERS
    )


@router.get("/311-pair.js")
def pairing_script():
    return FileResponse(
        STATIC / "311-pair.js", media_type="application/javascript", headers=HEADERS
    )


def bearer(header):
    match = re.fullmatch(r"Bearer ([A-Za-z0-9_-]{20,80})", header or "")
    if not match:
        raise HTTPException(
            403,
            "A private pairing code or phone credential is required",
            headers=HEADERS,
        )
    return match[1]


def response(action):
    try:
        return JSONResponse(action(), headers=HEADERS)
    except PermissionError:
        raise HTTPException(
            403,
            "Pairing code or phone credential is invalid or expired",
            headers=HEADERS,
        ) from None
    except BlockingIOError:
        raise HTTPException(503, "Please retry in a moment", headers=HEADERS) from None
    except ValueError:
        raise HTTPException(
            400, "The push subscription could not be used", headers=HEADERS
        ) from None


@router.get("/311-push/key")
def key(authorization: str | None = Header(default=None)):
    return response(lambda: {"key": push_device.public_key(bearer(authorization))})


class Keys(BaseModel):
    auth: str = Field(max_length=32)
    p256dh: str = Field(max_length=100)


class Subscription(BaseModel):
    endpoint: str = Field(max_length=2048)
    keys: Keys


@router.post("/311-push/enroll")
def pair(subscription: Subscription, authorization: str | None = Header(default=None)):
    return response(
        lambda: {
            "device": push_device.enroll(
                bearer(authorization), subscription.model_dump()
            )
        }
    )


@router.post("/311-push/test")
def test_notice(authorization: str | None = Header(default=None)):
    def action():
        device = push_device.authorize_device(bearer(authorization))
        push_notices.issue(
            device,
            "device-test",
            url="/operator/311",
            test=True,
            body="Your 311 alert test. Tap this notification to confirm it reached you.",
            expires=time.time() + 1800,
        )
        return push_notices.test_status(device)

    return response(action)


@router.get("/311-push/status")
def device_status(authorization: str | None = Header(default=None)):
    return response(
        lambda: push_notices.test_status(
            push_device.authorize_device(bearer(authorization))
        )
    )


class Acknowledgement(BaseModel):
    topic: str = Field(pattern=r"^[a-f0-9]{32}$")
    token: str = Field(pattern=r"^[A-Za-z0-9_-]{40}$")
    kind: Literal["shown", "opened"]


@router.post("/311-push/ack")
def ack(receipt: Acknowledgement):
    def action():
        push_notices.acknowledge(receipt.topic, receipt.token, receipt.kind)
        return {"ok": True}

    return response(action)
