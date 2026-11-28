from __future__ import annotations

import argparse
import copy
import datetime as dt
import hashlib
import hmac
import json
import os
import re
import sys
import zipfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import httpx

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from packages.local_env import load_local_env_file
from packages.run_lock import try_file_lock
from scripts.sync_chat_export_inbox import (
    AuditPipelineError,
    DEFAULT_SINCE,
    ModelReviewIncompleteError,
    _is_ready_export,
    next_export_retry,
    retry_is_deferred,
    run_import_and_audit,
)

load_local_env_file(ROOT / ".env")

LOCAL_CLOUD_EXPORT_DIR = ROOT / "incoming" / "cloud_chat_exports"
DEFAULT_STATE_PATH = Path.home() / ".local" / "state" / "tenant-issue-os" / "cloud-chat-export-sync.json"
DEFAULT_MAX_BYTES = 512 * 1024 * 1024
DEFAULT_MAX_EXPORTS = 5
DEFAULT_MAX_LIST_PAGES = 100
CLOUD_STATE_SCHEMA_VERSION = 2
CLOUD_RECEIPT_VERSION = 1
DEFAULT_MAX_RECEIPTS = 100
RECEIPT_STAGE_NAMES = (
    "upload",
    "discovery",
    "download",
    "processing",
    "audit",
    "sheet_sync",
    "sheet_readback",
    "acknowledgement",
)
RECEIPT_STAGE_STATES = {
    "complete",
    "pending",
    "running",
    "not_started",
    "not_reported",
    "not_requested",
    "blocked_model_review",
    "error",
}
SAFE_AUDIT_KEYS = (
    "parsed_messages",
    "audited_messages",
    "matched_messages",
    "missing_db_messages",
    "missing_decisions",
    "llm_review_required",
    "llm_review_completed",
    "source_reviews_adjudicated",
    "llm_review_not_applicable",
    "llm_review_missing",
    "llm_review_failed",
    "review_roster_rows",
    "unique_physical_message_ids",
    "unique_stored_messages",
    "colliding_base_message_ids",
    "collision_followup_occurrences",
)


class CloudReceiverError(RuntimeError):
    pass


class LegacyReceiptCertificationError(CloudReceiverError):
    pass


@dataclass(frozen=True)
class ReceiverConfig:
    base_url: str
    pull_token: str


def _now() -> str:
    return dt.datetime.now(dt.UTC).isoformat().replace("+00:00", "Z")


def _load_state(path: Path) -> dict[str, Any]:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return {}
    return data if isinstance(data, dict) else {}


def _save_state(path: Path, state: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{os.getpid()}.partial")
    temporary.write_text(json.dumps(state, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    temporary.chmod(0o600)
    os.replace(temporary, path)


def _stage(state: str, *, at: str | None = None) -> dict[str, str]:
    result = {"state": state}
    if at:
        result["at"] = at
    return result


def _receipts(state: dict[str, Any]) -> dict[str, dict[str, Any]]:
    receipts = state.get("receipts")
    if not isinstance(receipts, dict):
        return {}
    normalized: dict[str, dict[str, Any]] = {}
    for stored_key, value in receipts.items():
        if not isinstance(value, dict):
            continue
        key = str(value.get("key") or stored_key or "").strip()
        if not key:
            continue
        value["key"] = key
        normalized[key] = value
    return normalized


def _timestamp_sort_value(value: Any) -> float:
    try:
        parsed = dt.datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return float("-inf")
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=dt.UTC)
    return parsed.timestamp()


def _receipt_sort_key(receipt: dict[str, Any]) -> tuple[float, float, str]:
    key = str(receipt.get("key") or "")
    uploaded_at = _timestamp_sort_value(receipt.get("uploaded_at"))
    keyed_at = _timestamp_sort_value(_uploaded_at_from_key(key))
    acknowledged_at = _timestamp_sort_value(receipt.get("acknowledged_at"))
    if (
        uploaded_at != float("-inf")
        and (keyed_at == float("-inf") or uploaded_at >= keyed_at)
        and (acknowledged_at == float("-inf") or uploaded_at <= acknowledged_at)
    ):
        effective_at = uploaded_at
    elif keyed_at != float("-inf") and (
        acknowledged_at == float("-inf") or keyed_at <= acknowledged_at
    ):
        effective_at = keyed_at
    else:
        effective_at = _timestamp_sort_value(receipt.get("discovered_at"))
    return effective_at, acknowledged_at, key


def _receipt_status(receipt: dict[str, Any]) -> str:
    if receipt.get("legacy_reconstructed") is True:
        return "legacy_unverified"
    stages = receipt.get("stages") if isinstance(receipt.get("stages"), dict) else {}
    stage_states = {
        name: str(stages.get(name, {}).get("state") or "not_started")
        if isinstance(stages.get(name), dict)
        else "not_started"
        for name in RECEIPT_STAGE_NAMES
    }
    if stage_states["audit"] == "blocked_model_review":
        return "blocked_model_review"
    if any(stage_states[name] == "error" for name in ("download", "processing")):
        return "processing_error"
    if stage_states["audit"] == "error":
        return "audit_error"
    if stage_states["sheet_sync"] == "error":
        return "sheet_sync_failed"
    if stage_states["sheet_readback"] == "error":
        return "sheet_readback_failed"
    if stage_states["acknowledgement"] == "error":
        return "acknowledgement_error"
    if stage_states["processing"] in {"pending", "running"} or stage_states["audit"] == "running":
        return "processing"
    if stage_states["audit"] != "complete":
        return "discovered"
    if stage_states["sheet_sync"] != "complete":
        return "sheet_sync_unverified" if stage_states["sheet_sync"] == "not_reported" else "sheet_sync_pending"
    if stage_states["sheet_readback"] != "complete":
        return (
            "sheet_readback_unverified"
            if stage_states["sheet_readback"] == "not_reported"
            else "sheet_readback_pending"
        )
    if stage_states["acknowledgement"] != "complete":
        return "pending_acknowledgement"
    return "ready"


def _set_receipt_stage(
    receipt: dict[str, Any],
    name: str,
    stage_state: str,
    *,
    at: str | None = None,
) -> None:
    stages = receipt.get("stages")
    if not isinstance(stages, dict):
        stages = {}
        receipt["stages"] = stages
    stages[name] = _stage(stage_state, at=at)
    receipt["updated_at"] = at or _now()
    receipt["status"] = _receipt_status(receipt)


def _new_receipt(record: dict[str, Any], *, discovered_at: str) -> dict[str, Any]:
    uploaded_at = str(record.get("uploaded_at") or "")
    receipt: dict[str, Any] = {
        "receipt_version": CLOUD_RECEIPT_VERSION,
        "source": "cloud_receiver",
        "key": str(record["key"]),
        "filename": str(record["filename"]),
        "size_bytes": int(record["size_bytes"]),
        "uploaded_at": uploaded_at,
        "discovered_at": discovered_at,
        "updated_at": discovered_at,
        "stages": {
            "upload": _stage("complete", at=uploaded_at or None),
            "discovery": _stage("complete", at=discovered_at),
            "download": _stage("pending"),
            "processing": _stage("pending"),
            "audit": _stage("pending"),
            "sheet_sync": _stage("pending"),
            "sheet_readback": _stage("not_reported"),
            "acknowledgement": _stage("pending"),
        },
    }
    receipt["status"] = _receipt_status(receipt)
    return receipt


def _uploaded_at_from_key(key: str) -> str:
    stamp = key.removeprefix("pending/").split("-", 1)[0]
    for pattern in ("%Y%m%dT%H%M%S%fZ", "%Y%m%dT%H%M%SZ"):
        try:
            return dt.datetime.strptime(stamp, pattern).replace(tzinfo=dt.UTC).isoformat().replace("+00:00", "Z")
        except ValueError:
            continue
    return ""


def _receipt_from_pending_acknowledgement(
    key: str,
    acknowledgement: dict[str, Any],
    *,
    recovered_at: str,
) -> dict[str, Any]:
    uploaded_at = _uploaded_at_from_key(key)
    filename_parts = key.removeprefix("pending/").split("-", 2)
    receipt: dict[str, Any] = {
        "receipt_version": CLOUD_RECEIPT_VERSION,
        "source": "cloud_receiver",
        "key": key,
        "filename": filename_parts[2] if len(filename_parts) == 3 else "",
        "uploaded_at": uploaded_at,
        "discovered_at": recovered_at,
        "updated_at": recovered_at,
        "recovered_from_pending_acknowledgement": True,
        "audit": compact_audit(acknowledgement.get("audit") if isinstance(acknowledgement.get("audit"), dict) else {}),
        "stages": {
            "upload": _stage("complete", at=uploaded_at or None),
            "discovery": _stage("complete", at=recovered_at),
            "download": _stage("complete"),
            "processing": _stage("complete"),
            "audit": _stage("complete"),
            # Legacy pending acknowledgements were only created after the
            # post-audit Sheet write returned successfully.
            "sheet_sync": _stage("complete"),
            "sheet_readback": _stage("not_reported"),
            "acknowledgement": _stage("pending"),
        },
    }
    sha256 = acknowledgement.get("sha256")
    if isinstance(sha256, str) and len(sha256) == 64:
        receipt["sha256"] = sha256
    receipt["status"] = _receipt_status(receipt)
    return receipt


def _reconstruct_staged_legacy_receipt(state: dict[str, Any], dest_dir: Path) -> None:
    if _receipts(state) or not dest_dir.is_dir():
        return
    candidates = [
        path
        for path in dest_dir.glob("cloud-*")
        if path.is_file() and path.suffix.casefold() in {".zip", ".txt"} and _is_ready_export(path)
    ]
    if not candidates:
        return
    staged = max(candidates, key=lambda path: path.stat().st_mtime_ns)
    observed_at = dt.datetime.fromtimestamp(staged.stat().st_mtime, tz=dt.UTC).isoformat().replace("+00:00", "Z")
    sha256 = _sha256_file(staged)
    key = f"legacy-local/{sha256}"
    receipt: dict[str, Any] = {
        "receipt_version": CLOUD_RECEIPT_VERSION,
        "source": "cloud_receiver",
        "key": key,
        "filename": staged.name,
        "size_bytes": staged.stat().st_size,
        "uploaded_at": "",
        "discovered_at": observed_at,
        "updated_at": _now(),
        "sha256": sha256,
        "staged_export": str(staged),
        "legacy_reconstructed": True,
        "stages": {
            "upload": _stage("complete"),
            "discovery": _stage("complete", at=observed_at),
            "download": _stage("complete", at=observed_at),
            "processing": _stage("not_reported"),
            "audit": _stage("not_reported"),
            "sheet_sync": _stage("not_reported"),
            "sheet_readback": _stage("not_reported"),
            "acknowledgement": _stage("not_reported"),
        },
    }
    receipt["status"] = _receipt_status(receipt)
    state["receipts"] = {key: receipt}


def _upsert_discovered_receipt(state: dict[str, Any], record: dict[str, Any], *, discovered_at: str) -> dict[str, Any]:
    receipts = state.setdefault("receipts", {})
    key = str(record["key"])
    existing = receipts.get(key)
    try:
        existing_version = int(existing.get("receipt_version") or 0) if isinstance(existing, dict) else 0
    except (TypeError, ValueError):
        existing_version = 0
    if not isinstance(existing, dict) or existing_version != CLOUD_RECEIPT_VERSION:
        existing = _new_receipt(record, discovered_at=discovered_at)
        receipts[key] = existing
    else:
        existing["uploaded_at"] = str(record.get("uploaded_at") or existing.get("uploaded_at") or "")
        existing["filename"] = str(record["filename"])
        existing["size_bytes"] = int(record["size_bytes"])
        _set_receipt_stage(existing, "discovery", "complete", at=discovered_at)
    return existing


def _refresh_receipt_index(state: dict[str, Any], *, max_receipts: int = DEFAULT_MAX_RECEIPTS) -> None:
    receipts = _receipts(state)
    pending_export_keys = state.get("pending_export_keys")
    pending_acknowledgements = state.get("pending_acknowledgements")
    required_keys = {
        str(key)
        for key in (pending_export_keys if isinstance(pending_export_keys, list) else [])
    } | {
        str(key)
        for key in (pending_acknowledgements if isinstance(pending_acknowledgements, dict) else {})
    }
    required = sorted(
        (receipt for key, receipt in receipts.items() if key in required_keys),
        key=_receipt_sort_key,
        reverse=True,
    )
    history = sorted(
        (receipt for key, receipt in receipts.items() if key not in required_keys),
        key=_receipt_sort_key,
        reverse=True,
    )
    # Pending work is operational state, not disposable history. Retain every
    # pending key even when it exceeds the history budget, while independently
    # bounding completed receipt history.
    retained = sorted(required + history[:max_receipts], key=_receipt_sort_key, reverse=True)
    state["receipts"] = {str(receipt["key"]): receipt for receipt in retained}
    state["latest_receipt_key"] = str(retained[0]["key"]) if retained else ""
    state["schema_version"] = CLOUD_STATE_SCHEMA_VERSION


def _save_cloud_state(path: Path, state: dict[str, Any]) -> None:
    _refresh_receipt_index(state)
    _save_state(path, state)


def _record_sheet_stages(receipt: dict[str, Any], audit: dict[str, Any], *, at: str) -> None:
    if audit.get("sheet_sync_complete") is True:
        _set_receipt_stage(receipt, "sheet_sync", "complete", at=at)
    elif audit.get("sheet_sync_complete") is False:
        _set_receipt_stage(receipt, "sheet_sync", "error", at=at)
    elif audit.get("sheet_sync_requested") is False:
        _set_receipt_stage(receipt, "sheet_sync", "not_requested", at=at)
    else:
        _set_receipt_stage(receipt, "sheet_sync", "not_reported", at=at)

    readback_values = [audit.get("sheet_readback_complete"), audit.get("sheet_readback_verified")]
    if any(value is True for value in readback_values):
        _set_receipt_stage(receipt, "sheet_readback", "complete", at=at)
    elif any(value is False for value in readback_values):
        _set_receipt_stage(receipt, "sheet_readback", "error", at=at)
    else:
        _set_receipt_stage(receipt, "sheet_readback", "not_reported", at=at)


def receiver_config(receiver_url: str | None = None, pull_token: str | None = None) -> ReceiverConfig | None:
    url = (receiver_url or os.environ.get("CLOUD_EXPORT_RECEIVER_URL") or "").strip().rstrip("/")
    token = (pull_token or os.environ.get("CLOUD_EXPORT_RECEIVER_PULL_TOKEN") or "").strip()
    if not url and not token:
        return None
    if not url or not token:
        raise CloudReceiverError("CLOUD_EXPORT_RECEIVER_URL and CLOUD_EXPORT_RECEIVER_PULL_TOKEN must both be set")
    parsed = urlparse(url)
    if parsed.scheme != "https" or not parsed.netloc or parsed.path not in {"", "/"}:
        raise CloudReceiverError("CLOUD_EXPORT_RECEIVER_URL must be an https origin without a path")
    return ReceiverConfig(base_url=url, pull_token=token)


def _authorized_headers(config: ReceiverConfig) -> dict[str, str]:
    return {"Authorization": f"Bearer {config.pull_token}"}


def _require_success(response: httpx.Response, action: str) -> None:
    if response.is_error:
        raise CloudReceiverError(f"cloud receiver {action} returned HTTP {response.status_code}")


def _json(response: httpx.Response, action: str) -> dict[str, Any]:
    _require_success(response, action)
    try:
        data = response.json()
    except ValueError as exc:
        raise CloudReceiverError(f"cloud receiver {action} returned invalid JSON") from exc
    if not isinstance(data, dict):
        raise CloudReceiverError(f"cloud receiver {action} returned an invalid response")
    return data


def _is_valid_export_record(value: Any, *, max_bytes: int) -> bool:
    if not isinstance(value, dict):
        return False
    key = value.get("key")
    filename = value.get("filename")
    download_url = value.get("download_url")
    size_bytes = value.get("size_bytes")
    if not isinstance(key, str) or not key.startswith("pending/") or ".." in key:
        return False
    if not isinstance(filename, str) or "/" in filename or "\\" in filename:
        return False
    if not filename.casefold().startswith("whatsapp chat") or Path(filename).suffix.casefold() not in {".zip", ".txt"}:
        return False
    if not isinstance(download_url, str) or urlparse(download_url).scheme != "https":
        return False
    return isinstance(size_bytes, int) and 0 < size_bytes <= max_bytes


def pending_exports(
    client: httpx.Client,
    config: ReceiverConfig,
    *,
    max_bytes: int,
    max_pages: int = DEFAULT_MAX_LIST_PAGES,
) -> list[dict[str, Any]]:
    if max_pages <= 0:
        raise ValueError("max_pages must be positive")
    records: list[dict[str, Any]] = []
    cursor: str | None = None
    seen_cursors: set[str] = set()
    for _page in range(max_pages):
        try:
            response = client.get(
                f"{config.base_url}/v1/exports",
                headers=_authorized_headers(config),
                params={"cursor": cursor} if cursor else None,
            )
        except httpx.HTTPError as exc:
            raise CloudReceiverError("cloud receiver export listing failed") from exc
        data = _json(response, "export listing")
        exports = data.get("exports")
        if not isinstance(exports, list):
            raise CloudReceiverError("cloud receiver export listing is missing exports")
        page_records = [record for record in exports if _is_valid_export_record(record, max_bytes=max_bytes)]
        if len(page_records) != len(exports):
            raise CloudReceiverError("cloud receiver returned an invalid export record")
        records.extend(page_records)

        if data.get("truncated") is not True:
            return sorted(records, key=lambda record: (str(record.get("uploaded_at") or ""), str(record["key"])))
        next_cursor = data.get("cursor")
        if not isinstance(next_cursor, str) or not next_cursor or next_cursor in seen_cursors:
            raise CloudReceiverError("cloud receiver pagination cursor is invalid")
        seen_cursors.add(next_cursor)
        cursor = next_cursor
    raise CloudReceiverError(f"cloud receiver export listing exceeded {max_pages} pages")


def completed_receipts(
    client: httpx.Client,
    config: ReceiverConfig,
) -> list[dict[str, Any]]:
    try:
        response = client.get(
            f"{config.base_url}/v1/receipts/latest",
            headers=_authorized_headers(config),
        )
    except httpx.HTTPError as exc:
        raise CloudReceiverError("cloud receiver latest receipt readback failed") from exc
    # Rolling upgrades can put the Mac client ahead of the Worker briefly.
    # The legacy receiver has no receipt endpoint, but its export listing and
    # acknowledgement contract remain valid, so treat only a genuine 404 as
    # "no remote receipt yet". Authentication and other failures still fail.
    if response.status_code == 404:
        return []
    data = _json(response, "latest receipt readback")
    receipt = data.get("receipt")
    if receipt is None:
        return []
    if not isinstance(receipt, dict):
        raise CloudReceiverError("cloud receiver latest receipt readback is invalid")
    return [receipt]


def _target_path(dest_dir: Path, record: dict[str, Any]) -> Path:
    digest = hashlib.sha256(str(record["key"]).encode("utf-8")).hexdigest()[:16]
    return dest_dir / f"cloud-{digest}-{record['filename']}"


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _sha256_remote_export(
    client: httpx.Client,
    record: dict[str, Any],
    *,
    max_bytes: int,
) -> str:
    """Hash one signed pending export without staging or acknowledging it."""
    expected_size = int(record["size_bytes"])
    if expected_size <= 0 or expected_size > max_bytes:
        raise CloudReceiverError("cloud receiver pending export exceeds its permitted size")
    digest = hashlib.sha256()
    total = 0
    try:
        with client.stream("GET", str(record["download_url"])) as response:
            _require_success(response, "pending export verification download")
            content_length = response.headers.get("Content-Length")
            if content_length:
                try:
                    declared_size = int(content_length)
                except ValueError as exc:
                    raise CloudReceiverError(
                        "cloud receiver pending export verification has an invalid Content-Length"
                    ) from exc
                if declared_size != expected_size or declared_size > max_bytes:
                    raise CloudReceiverError(
                        "cloud receiver pending export verification size does not match its listing"
                    )
            for chunk in response.iter_bytes(chunk_size=1024 * 1024):
                total += len(chunk)
                if total > max_bytes or total > expected_size:
                    raise CloudReceiverError(
                        "cloud receiver pending export verification exceeded its permitted size"
                    )
                digest.update(chunk)
    except httpx.HTTPError as exc:
        raise CloudReceiverError("cloud receiver pending export verification download failed") from exc
    if total != expected_size:
        raise CloudReceiverError(
            "cloud receiver pending export verification size does not match its listing"
        )
    return digest.hexdigest()


def _validate_download(path: Path, *, expected_size: int) -> None:
    if not path.is_file() or path.stat().st_size != expected_size or path.stat().st_size <= 0:
        raise CloudReceiverError(f"downloaded export is incomplete: {path.name}")
    if path.suffix.casefold() == ".zip" and not zipfile.is_zipfile(path):
        raise CloudReceiverError(f"downloaded export is not a valid ZIP: {path.name}")
    if not _is_ready_export(path):
        raise CloudReceiverError(f"downloaded export is not ready: {path.name}")


def download_export(
    client: httpx.Client,
    record: dict[str, Any],
    *,
    dest_dir: Path,
    max_bytes: int,
) -> Path:
    target = _target_path(dest_dir, record)
    expected_size = int(record["size_bytes"])
    if target.exists():
        try:
            _validate_download(target, expected_size=expected_size)
            return target
        except CloudReceiverError:
            target.unlink(missing_ok=True)

    dest_dir.mkdir(parents=True, exist_ok=True)
    temporary = target.with_name(f".{target.name}.{os.getpid()}.partial")
    total = 0
    try:
        temporary.unlink(missing_ok=True)
        try:
            with client.stream("GET", str(record["download_url"])) as response:
                _require_success(response, "export download")
                content_length = response.headers.get("Content-Length")
                if content_length:
                    try:
                        declared_size = int(content_length)
                    except ValueError as exc:
                        raise CloudReceiverError("cloud receiver download has an invalid Content-Length") from exc
                    if declared_size != expected_size or declared_size > max_bytes:
                        raise CloudReceiverError("cloud receiver download size does not match the signed export")
                with temporary.open("wb") as handle:
                    for chunk in response.iter_bytes(chunk_size=1024 * 1024):
                        total += len(chunk)
                        if total > max_bytes or total > expected_size:
                            raise CloudReceiverError("cloud receiver download exceeded its permitted size")
                        handle.write(chunk)
                    handle.flush()
                    os.fsync(handle.fileno())
        except httpx.HTTPError as exc:
            raise CloudReceiverError("cloud receiver export download failed") from exc
        if total != expected_size:
            raise CloudReceiverError("cloud receiver download size does not match the export record")
        _validate_download(temporary, expected_size=expected_size)
        os.replace(temporary, target)
        return target
    except Exception:
        temporary.unlink(missing_ok=True)
        raise


def compact_audit(summary: dict[str, Any]) -> dict[str, int]:
    return {
        key: int(summary[key])
        for key in SAFE_AUDIT_KEYS
        if type(summary.get(key)) is int and summary[key] >= 0
    }


def _timestamp_text(value: Any) -> str:
    if not isinstance(value, str) or _timestamp_sort_value(value) == float("-inf"):
        return ""
    return value


def _compact_receipt_stages(receipt: dict[str, Any]) -> dict[str, dict[str, str]]:
    supplied = receipt.get("stages")
    if not isinstance(supplied, dict):
        supplied = {}
    stages: dict[str, dict[str, str]] = {}
    for name in RECEIPT_STAGE_NAMES:
        value = supplied.get(name)
        state = str(value.get("state") or "") if isinstance(value, dict) else ""
        if state not in RECEIPT_STAGE_STATES:
            state = "not_reported"
        at = _timestamp_text(value.get("at")) if isinstance(value, dict) else ""
        stages[name] = _stage(state, at=at or None)
    return stages


def compact_pipeline_receipt(receipt: dict[str, Any]) -> dict[str, Any]:
    return {
        "receipt_version": CLOUD_RECEIPT_VERSION,
        "source": "cloud_receiver",
        "uploaded_at": _timestamp_text(receipt.get("uploaded_at")) or None,
        "discovered_at": _timestamp_text(receipt.get("discovered_at")) or None,
        "stages": _compact_receipt_stages(receipt),
    }


def _merge_completed_receipts(state: dict[str, Any], remote_receipts: list[dict[str, Any]]) -> int:
    merged = 0
    for remote in remote_receipts:
        key = remote.get("key")
        acknowledged_at = _timestamp_text(remote.get("acknowledged_at"))
        if not isinstance(key, str) or not key.startswith("pending/") or ".." in key or not acknowledged_at:
            continue
        try:
            receipt_version = int(remote.get("receipt_version") or 0)
        except (TypeError, ValueError):
            receipt_version = 0
        if receipt_version == CLOUD_RECEIPT_VERSION and isinstance(remote.get("stages"), dict):
            completed = {
                "receipt_version": CLOUD_RECEIPT_VERSION,
                "source": "cloud_receiver",
                "key": key,
                "uploaded_at": _timestamp_text(remote.get("uploaded_at")) or _uploaded_at_from_key(key),
                "discovered_at": _timestamp_text(remote.get("discovered_at")) or acknowledged_at,
                "updated_at": _timestamp_text(remote.get("updated_at")) or acknowledged_at,
                "acknowledged_at": acknowledged_at,
                "audit": compact_audit(remote.get("audit") if isinstance(remote.get("audit"), dict) else {}),
                "stages": _compact_receipt_stages(remote),
                "recovered_from_cloud_receipt": True,
            }
            completed["stages"]["acknowledgement"] = _stage("complete", at=acknowledged_at)
        else:
            completed = _receipt_from_pending_acknowledgement(key, remote, recovered_at=acknowledged_at)
            completed["recovered_from_cloud_receipt"] = True
            completed["stages"]["acknowledgement"] = _stage("complete", at=acknowledged_at)
            completed["acknowledged_at"] = acknowledged_at
        sha256 = remote.get("sha256")
        if isinstance(sha256, str) and len(sha256) == 64:
            completed["sha256"] = sha256
        completed["status"] = _receipt_status(completed)
        existing = state["receipts"].get(key)
        if isinstance(existing, dict) and not (
            existing.get("sha256") and completed.get("sha256") and completed["sha256"] != existing["sha256"]
        ):
            local_audit = existing.get("audit") or {}
            remote_audit = completed["audit"]
            # Older receivers omit these two counters. Retain their verified
            # local values only for the very same archive and reported totals.
            if (sha256 == existing.get("sha256") and isinstance(sha256, str) and re.fullmatch(r"[0-9a-f]{64}", sha256)
                    and "source_reviews_adjudicated" in local_audit
                    and source_review_counts_reconcile(local_audit)):
                counts = ("audited_messages", "llm_review_required", "llm_review_completed")
                extra = ("source_reviews_adjudicated", "llm_review_not_applicable", "unique_stored_messages")
                if (all(remote_audit.get(k) == local_audit[k] for k in counts)
                        and all(remote_audit[k] == local_audit[k] for k in extra
                                if k in local_audit and k in remote_audit)):
                    # Retain only missing details. Existing remote facts are authoritative.
                    for k in extra:
                        if k in local_audit:
                            remote_audit.setdefault(k, local_audit[k])
                elif existing.get("status") == "ready":
                    completed["stages"]["audit"] = _stage("error", at=acknowledged_at)
                    completed["last_error"] = "local and remote review counts disagree"
                    completed["status"] = _receipt_status(completed)
            for name in ("filename", "size_bytes", "staged_export"):
                if existing.get(name) is not None:
                    completed[name] = existing[name]
        state["receipts"][key] = completed
        merged += 1
    return merged


def acknowledge_export(client: httpx.Client, config: ReceiverConfig, acknowledgement: dict[str, Any]) -> dict[str, Any]:
    try:
        response = client.post(
            f"{config.base_url}/v1/exports/ack",
            headers=_authorized_headers(config),
            json=acknowledgement,
        )
    except httpx.HTTPError as exc:
        raise CloudReceiverError("cloud receiver export acknowledgement failed") from exc
    data = _json(response, "export acknowledgement")
    if data.get("acknowledged") is not True:
        raise CloudReceiverError("cloud receiver did not acknowledge the export")
    return data


def _pending_acknowledgements(state: dict[str, Any]) -> dict[str, dict[str, Any]]:
    pending = state.get("pending_acknowledgements")
    if isinstance(pending, dict):
        return {str(key): value for key, value in pending.items() if isinstance(value, dict)}
    return {}


def _certification_count(summary: dict[str, Any], name: str) -> int:
    value = summary.get(name)
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise LegacyReceiptCertificationError(
            f"legacy receipt audit is missing a valid {name} count"
        )
    return value


def source_review_counts_reconcile(summary: dict[str, Any]) -> bool:
    """Older receipts predate source-adjudication reporting; new receipts account for every row."""
    if "source_reviews_adjudicated" not in summary:
        return True
    fields = ("llm_review_required", "llm_review_completed", "source_reviews_adjudicated", "llm_review_not_applicable", "audited_messages")
    if any(type(summary.get(k)) is not int or summary[k] < 0 for k in fields):
        return False
    return (summary["llm_review_required"] == summary["llm_review_completed"]
            and summary["llm_review_required"] + summary["source_reviews_adjudicated"] + summary["llm_review_not_applicable"] == summary["audited_messages"])


def _require_certifiable_audit(summary: Any) -> dict[str, int]:
    """Require every success signal produced by the full import/audit pipeline."""
    if not isinstance(summary, dict):
        raise LegacyReceiptCertificationError("legacy receipt audit returned an invalid summary")
    if summary.get("ok") is not True:
        raise LegacyReceiptCertificationError("legacy receipt audit did not report success")

    parsed = _certification_count(summary, "parsed_messages")
    audited = _certification_count(summary, "audited_messages")
    matched = _certification_count(summary, "matched_messages")
    unique = _certification_count(summary, "unique_physical_message_ids")
    if parsed <= 0 or audited <= 0:
        raise LegacyReceiptCertificationError("legacy receipt audit did not inspect any messages")
    if audited > parsed or matched != audited or unique != audited:
        raise LegacyReceiptCertificationError(
            "legacy receipt audit message reconciliation is incomplete"
        )
    if _certification_count(summary, "missing_db_messages") != 0:
        raise LegacyReceiptCertificationError("legacy receipt audit has messages missing from the database")
    if _certification_count(summary, "missing_decisions") != 0:
        raise LegacyReceiptCertificationError("legacy receipt audit has missing decisions")
    if not source_review_counts_reconcile(summary):
        raise LegacyReceiptCertificationError("legacy receipt source and model review counts do not reconcile")
    if summary.get("llm_review_complete") is not True:
        raise LegacyReceiptCertificationError("legacy receipt model review is incomplete")
    if _certification_count(summary, "llm_review_missing") != 0:
        raise LegacyReceiptCertificationError("legacy receipt model review has missing results")
    if _certification_count(summary, "llm_review_failed") != 0:
        raise LegacyReceiptCertificationError("legacy receipt model review has failed results")
    if summary.get("sheet_sync_requested") is not True or summary.get("sheet_sync_complete") is not True:
        raise LegacyReceiptCertificationError("legacy receipt Sheet sync is not verified complete")
    if (
        summary.get("sheet_readback_requested") is not True
        or summary.get("sheet_readback_verified") is not True
    ):
        raise LegacyReceiptCertificationError("legacy receipt Sheet readback is not verified complete")
    readback = summary.get("sheet_readback_audit")
    if not isinstance(readback, dict) or readback.get("ok") is not True:
        raise LegacyReceiptCertificationError("legacy receipt Sheet readback audit is missing or failed")
    return compact_audit(summary)


def _select_legacy_receipt(
    state: dict[str, Any],
    *,
    receipt_key: str | None,
) -> tuple[str, dict[str, Any]]:
    receipts = _receipts(state)
    selected_key = receipt_key if receipt_key is not None else state.get("latest_receipt_key")
    if not isinstance(selected_key, str) or not selected_key.strip():
        raise LegacyReceiptCertificationError(
            "legacy receipt certification requires an exact receipt key or a saved latest receipt"
        )
    selected_key = selected_key.strip()
    receipt = receipts.get(selected_key)
    if not isinstance(receipt, dict) or str(receipt.get("key") or "") != selected_key:
        raise LegacyReceiptCertificationError(f"legacy receipt was not found: {selected_key}")
    if receipt.get("legacy_reconstructed") is not True:
        raise LegacyReceiptCertificationError(f"selected receipt is not legacy reconstructed: {selected_key}")
    if receipt.get("receipt_version") != CLOUD_RECEIPT_VERSION:
        raise LegacyReceiptCertificationError(f"selected legacy receipt has an unsupported version: {selected_key}")
    stages = receipt.get("stages")
    if not isinstance(stages, dict) or any(
        not isinstance(stages.get(name), dict) or stages[name].get("state") != "complete"
        for name in ("upload", "discovery", "download")
    ):
        raise LegacyReceiptCertificationError(
            f"selected legacy receipt is missing reconstructed source stages: {selected_key}"
        )
    if selected_key in _pending_acknowledgements(state):
        raise LegacyReceiptCertificationError(
            f"selected legacy receipt has a conflicting pending acknowledgement: {selected_key}"
        )
    return selected_key, receipt


def _validate_legacy_staged_export(
    receipt: dict[str, Any],
    *,
    receipt_key: str,
    dest_dir: Path,
    max_bytes: int,
) -> tuple[Path, str, int]:
    staged_value = receipt.get("staged_export")
    if not isinstance(staged_value, str) or not staged_value.strip():
        raise LegacyReceiptCertificationError("selected legacy receipt has no staged export")
    staged = Path(staged_value).expanduser().resolve()
    allowed_dir = dest_dir.expanduser().resolve()
    if not staged.is_relative_to(allowed_dir):
        raise LegacyReceiptCertificationError(
            "selected legacy receipt staged export is outside the configured cloud export directory"
        )
    try:
        size_bytes = int(receipt.get("size_bytes"))
    except (TypeError, ValueError) as exc:
        raise LegacyReceiptCertificationError(
            "selected legacy receipt has an invalid staged export size"
        ) from exc
    if size_bytes <= 0 or size_bytes > max_bytes:
        raise LegacyReceiptCertificationError(
            "selected legacy receipt staged export size is outside the permitted range"
        )
    try:
        _validate_download(staged, expected_size=size_bytes)
    except (CloudReceiverError, OSError) as exc:
        raise LegacyReceiptCertificationError(
            f"selected legacy receipt staged export is invalid: {staged.name}"
        ) from exc

    expected_sha256 = receipt.get("sha256")
    if not isinstance(expected_sha256, str) or not re.fullmatch(r"[a-f0-9]{64}", expected_sha256):
        raise LegacyReceiptCertificationError("selected legacy receipt has an invalid SHA256")
    if receipt_key != f"legacy-local/{expected_sha256}":
        raise LegacyReceiptCertificationError(
            "selected legacy receipt key does not bind its recorded SHA256"
        )
    observed_sha256 = _sha256_file(staged)
    if not hmac.compare_digest(observed_sha256, expected_sha256):
        raise LegacyReceiptCertificationError(
            "selected legacy receipt staged export SHA256 does not match its receipt"
        )
    return staged, expected_sha256, size_bytes


def _certify_legacy_receipt_unlocked(
    config: ReceiverConfig,
    *,
    dest_dir: Path,
    state_path: Path,
    receipt_key: str | None,
    since: str,
    max_bytes: int,
    client: httpx.Client | None,
) -> dict[str, Any]:
    if max_bytes <= 0:
        raise ValueError("max_bytes must be positive")
    state = _load_state(state_path)
    selected_key, receipt = _select_legacy_receipt(state, receipt_key=receipt_key)
    staged, expected_sha256, size_bytes = _validate_legacy_staged_export(
        receipt,
        receipt_key=selected_key,
        dest_dir=dest_dir,
        max_bytes=max_bytes,
    )

    # This is intentionally a full rerun: import, strict decision audit, model
    # review, Sheet synchronization, and live Sheet readback all happen here.
    audit_result = run_import_and_audit(staged, since=since)
    audit = audit_result.get("audit_summary") if isinstance(audit_result, dict) else None
    compacted_audit = _require_certifiable_audit(audit)

    owns_client = client is None
    if client is None:
        client = httpx.Client(
            timeout=httpx.Timeout(connect=30.0, read=900.0, write=30.0, pool=30.0),
            follow_redirects=False,
        )
    try:
        # /v1/exports is authenticated. Hash every same-size pending payload so
        # a renamed export cannot be mistaken for an already acknowledged one.
        pending = pending_exports(client, config, max_bytes=max_bytes)
        same_size_hashed = 0
        for record in pending:
            if int(record["size_bytes"]) != size_bytes:
                continue
            same_size_hashed += 1
            remote_sha256 = _sha256_remote_export(client, record, max_bytes=max_bytes)
            if hmac.compare_digest(remote_sha256, expected_sha256):
                raise LegacyReceiptCertificationError(
                    "matching cloud export remains pending; run the normal cloud export sync first"
                )
    finally:
        if owns_client:
            client.close()

    # Revalidate after the long-running audit and receiver checks so a changed
    # local file can never be promoted using an earlier digest.
    final_staged, final_sha256, final_size = _validate_legacy_staged_export(
        receipt,
        receipt_key=selected_key,
        dest_dir=dest_dir,
        max_bytes=max_bytes,
    )
    if final_staged != staged or final_size != size_bytes or not hmac.compare_digest(
        final_sha256, expected_sha256
    ):
        raise LegacyReceiptCertificationError(
            "selected legacy receipt staged export changed during certification"
        )

    certified_at = _now()
    promoted_state = copy.deepcopy(state)
    promoted_state["receipts"] = _receipts(promoted_state)
    promoted_state["pending_acknowledgements"] = _pending_acknowledgements(promoted_state)
    promoted_receipt = promoted_state["receipts"][selected_key]
    promoted_receipt["audit"] = compacted_audit
    promoted_receipt["legacy_certification"] = {
        "certified_at": certified_at,
        "receipt_key": selected_key,
        "staged_export": str(staged),
        "sha256": expected_sha256,
        "size_bytes": size_bytes,
        "since": since,
        "receiver_origin": config.base_url,
        "pending_exports_checked": len(pending),
        "same_size_pending_exports_hashed": same_size_hashed,
        "matching_pending_exports": 0,
        "audit": compacted_audit,
        "basis": [
            "staged_export_valid_and_sha256_matched",
            "full_import_and_audit_completed",
            "database_and_decision_reconciliation_completed",
            "model_review_completed",
            "sheet_sync_completed",
            "sheet_readback_verified",
            "authenticated_receiver_has_no_matching_pending_export",
        ],
    }
    promoted_receipt["acknowledgement_basis"] = (
        "certified_absent_from_authenticated_pending_export_listing"
    )
    promoted_receipt.pop("last_error", None)
    for stage_name in ("processing", "audit", "sheet_sync", "sheet_readback", "acknowledgement"):
        _set_receipt_stage(promoted_receipt, stage_name, "complete", at=certified_at)
    # Preserve reconstruction provenance in legacy_certification, but only
    # remove the unverified marker after every check above has succeeded.
    promoted_receipt.pop("legacy_reconstructed", None)
    promoted_receipt["status"] = _receipt_status(promoted_receipt)
    promoted_state["pending_export_keys"] = [str(record["key"]) for record in pending]
    promoted_state["last_checked_at"] = certified_at
    promoted_state["last_legacy_receipt_certification_at"] = certified_at
    promoted_state["last_legacy_receipt_certification_key"] = selected_key
    _save_cloud_state(state_path, promoted_state)
    return {
        "ok": True,
        "action": "legacy_receipt_certified",
        "receipt_key": selected_key,
        "staged_export": str(staged),
        "sha256": expected_sha256,
        "audit": compacted_audit,
        "pending_exports_checked": len(pending),
        "same_size_pending_exports_hashed": same_size_hashed,
        "state_path": str(state_path),
    }


def certify_legacy_receipt(
    config: ReceiverConfig,
    *,
    dest_dir: Path = LOCAL_CLOUD_EXPORT_DIR,
    state_path: Path = DEFAULT_STATE_PATH,
    receipt_key: str | None = None,
    since: str = DEFAULT_SINCE,
    max_bytes: int = DEFAULT_MAX_BYTES,
    client: httpx.Client | None = None,
) -> dict[str, Any]:
    """Re-verify one persisted legacy receipt and promote it atomically."""
    lock_path = state_path.parent / "chat-export-pipeline.lock"
    with try_file_lock(lock_path) as acquired:
        if not acquired:
            return {
                "ok": True,
                "action": "skipped_concurrent_run",
                "receipt_key": receipt_key or "",
                "state_path": str(state_path),
            }
        return _certify_legacy_receipt_unlocked(
            config,
            dest_dir=dest_dir,
            state_path=state_path,
            receipt_key=receipt_key,
            since=since,
            max_bytes=max_bytes,
            client=client,
        )


def _retry_key(config: ReceiverConfig, record: dict[str, Any], since: str) -> str:
    # Shared runner caches hold only hashed identities and retry times/counters.
    identity = json.dumps([config.base_url, record["key"], record["size_bytes"], since])
    return hashlib.sha256(identity.encode("utf-8")).hexdigest()


def _load_retries(path: Path) -> dict[str, dict[str, Any]]:
    retries: dict[str, dict[str, Any]] = {}
    for key, value in _load_state(path).items():
        if len(key) != 64 or any(character not in "0123456789abcdef" for character in key) or not isinstance(value, dict):
            continue
        retries[key] = {field: value[field] for field in ("attempts", "last_failed_at", "next_retry_at") if field in value}
    return retries


def _run_once_unlocked(
    config: ReceiverConfig,
    *,
    dest_dir: Path = LOCAL_CLOUD_EXPORT_DIR,
    state_path: Path = DEFAULT_STATE_PATH,
    since: str = DEFAULT_SINCE,
    max_bytes: int = DEFAULT_MAX_BYTES,
    max_exports: int = DEFAULT_MAX_EXPORTS,
    client: httpx.Client | None = None,
    retry_state_path: Path | None = None,
    force: bool = False,
) -> dict[str, Any]:
    if max_bytes <= 0 or max_exports <= 0:
        raise ValueError("max_bytes and max_exports must be positive")
    state = _load_state(state_path)
    state["schema_version"] = CLOUD_STATE_SCHEMA_VERSION
    state["receipts"] = _receipts(state)
    state["last_checked_at"] = _now()
    state["pending_acknowledgements"] = _pending_acknowledgements(state)
    retry_state_path = retry_state_path or Path(os.environ.get("CLOUD_EXPORT_RETRY_STATE_PATH") or state_path.with_name(state_path.stem + "-retries.json"))
    retries = _load_retries(retry_state_path)
    _reconstruct_staged_legacy_receipt(state, dest_dir)
    owns_client = client is None
    if client is None:
        client = httpx.Client(timeout=httpx.Timeout(connect=30.0, read=900.0, write=30.0, pool=30.0), follow_redirects=False)
    try:
        remote_receipts = completed_receipts(client, config)
        recovered_cloud_receipts = _merge_completed_receipts(state, remote_receipts)
        state["last_remote_receipt_sync_at"] = _now()
        recovered_acks = 0
        failed_acks = 0
        first_error: Exception | None = None
        for key in list(state["pending_acknowledgements"]):
            receipt = state["receipts"].get(key)
            stages = receipt.get("stages") if isinstance(receipt, dict) else None
            acknowledgement_stage = stages.get("acknowledgement") if isinstance(stages, dict) else None
            if isinstance(acknowledgement_stage, dict) and acknowledgement_stage.get("state") == "complete":
                del state["pending_acknowledgements"][key]
                receipt.pop("next_retry_at", None)
                recovered_acks += 1
        _save_cloud_state(state_path, state)
        for key, acknowledgement in list(state["pending_acknowledgements"].items()):
            receipt = state["receipts"].get(key)
            if not isinstance(receipt, dict):
                receipt = _receipt_from_pending_acknowledgement(key, acknowledgement, recovered_at=_now())
                state["receipts"][key] = receipt
            _set_receipt_stage(receipt, "acknowledgement", "pending")
            acknowledgement["pipeline_receipt"] = compact_pipeline_receipt(receipt)
            _save_cloud_state(state_path, state)
            try:
                acknowledge_export(client, config, acknowledgement)
            except Exception as exc:
                _set_receipt_stage(receipt, "acknowledgement", "error", at=_now())
                _save_cloud_state(state_path, state)
                failed_acks += 1
                first_error = first_error or exc
                continue
            del state["pending_acknowledgements"][key]
            receipt.pop("next_retry_at", None)
            _set_receipt_stage(receipt, "acknowledgement", "complete", at=_now())
            recovered_acks += 1
            _save_cloud_state(state_path, state)

        records = pending_exports(client, config, max_bytes=max_bytes)
        keys = {_retry_key(config, record, since) for record in records}
        retries = {key: value for key, value in retries.items() if key in keys}
        now = dt.datetime.now(dt.UTC)
        unaudited = [record for record in reversed(records) if record["key"] not in state["pending_acknowledgements"]]
        eligible = [record for record in unaudited if force or not retry_is_deferred(retries.get(_retry_key(config, record, since)), now=now)]
        # Preserve newest-first order within fresh/retry groups and let fresh
        # uploads through before old failed exports consume the run budget.
        eligible.sort(key=lambda record: _retry_key(config, record, since) in retries)
        state["pending_export_keys"] = [str(record["key"]) for record in records]
        discovered_at = _now()
        for record in records:
            _upsert_discovered_receipt(state, record, discovered_at=discovered_at)
        _save_cloud_state(state_path, state)
        processed: list[dict[str, Any]] = []
        blocked: list[dict[str, Any]] = []
        failed_exports = 0
        for record in unaudited:
            retry = retries.get(_retry_key(config, record, since))
            receipt = state["receipts"][str(record["key"])]
            if not force and retry and retry_is_deferred(retry, now=now):
                receipt["next_retry_at"] = retry.get("next_retry_at")
                if receipt.get("status") == "blocked_model_review":
                    blocked.append({"key": record["key"], "reason": str(receipt.get("last_error") or "model_review_incomplete"), "audit": compact_audit(receipt.get("audit") or {})})

        def schedule_retry(record: dict[str, Any]) -> None:
            retry_key = _retry_key(config, record, since)
            retries[retry_key] = next_export_retry(retries.get(retry_key), now=dt.datetime.now(dt.UTC))
            state["receipts"][str(record["key"])]["next_retry_at"] = retries[retry_key]["next_retry_at"]
            _save_state(retry_state_path, retries)

        # A stale blocked export must not prevent a newer iPhone upload from
        # reaching the database. Receiver acknowledgement still waits for a
        # complete model review.
        for record in eligible[:max_exports]:
            receipt = state["receipts"][str(record["key"])]
            try:
                staged = download_export(client, record, dest_dir=dest_dir, max_bytes=max_bytes)
            except Exception as exc:
                _set_receipt_stage(receipt, "download", "error", at=_now())
                schedule_retry(record)
                _save_cloud_state(state_path, state)
                failed_exports += 1
                first_error = first_error or exc
                continue
            downloaded_at = _now()
            receipt["sha256"] = _sha256_file(staged)
            receipt["staged_export"] = str(staged)
            _set_receipt_stage(receipt, "download", "complete", at=downloaded_at)
            _set_receipt_stage(receipt, "processing", "running", at=downloaded_at)
            _set_receipt_stage(receipt, "audit", "running", at=downloaded_at)
            # Listing and downloading succeeded for this attempt. Keep earlier
            # failures on their own receipts, and keep any new failure this run.
            if first_error is None:
                state["last_error"] = ""
            _save_cloud_state(state_path, state)
            try:
                audit = run_import_and_audit(staged, since=since)["audit_summary"]
            except ModelReviewIncompleteError as exc:
                schedule_retry(record)
                if exc.reason != "insufficient_quota":
                    failed_at = _now()
                    _set_receipt_stage(receipt, "processing", "error", at=failed_at)
                    _set_receipt_stage(receipt, "audit", "error", at=failed_at)
                    receipt["last_error"] = str(exc)[:1000]
                    receipt["audit"] = compact_audit(exc.summary)
                    _save_cloud_state(state_path, state)
                    failed_exports += 1
                    first_error = first_error or exc
                    continue
                blocked_at = _now()
                _set_receipt_stage(receipt, "processing", "complete", at=blocked_at)
                _set_receipt_stage(receipt, "audit", "blocked_model_review", at=blocked_at)
                receipt["last_error"] = exc.reason
                receipt["audit"] = compact_audit(exc.summary)
                _save_cloud_state(state_path, state)
                blocked.append(
                    {
                        "key": record["key"],
                        "reason": exc.reason,
                        "audit": compact_audit(exc.summary),
                    }
                )
                continue
            except AuditPipelineError as exc:
                schedule_retry(record)
                failed_at = _now()
                receipt["last_error"] = str(exc)[:1000]
                receipt["audit"] = compact_audit(exc.summary)
                _set_receipt_stage(receipt, "processing", "complete", at=failed_at)
                audit_complete = (
                    int(exc.summary.get("parsed_messages") or 0) > 0
                    and int(exc.summary.get("missing_db_messages") or 0) == 0
                    and int(exc.summary.get("missing_decisions") or 0) == 0
                    and exc.summary.get("llm_review_complete") is not False
                )
                if audit_complete:
                    _set_receipt_stage(receipt, "audit", "complete", at=failed_at)
                    _record_sheet_stages(receipt, exc.summary, at=failed_at)
                else:
                    _set_receipt_stage(receipt, "audit", "error", at=failed_at)
                    _set_receipt_stage(receipt, "sheet_sync", "not_started", at=failed_at)
                    _set_receipt_stage(receipt, "sheet_readback", "not_reported", at=failed_at)
                _save_cloud_state(state_path, state)
                failed_exports += 1
                first_error = first_error or exc
                continue
            except Exception as exc:
                schedule_retry(record)
                failed_at = _now()
                _set_receipt_stage(receipt, "processing", "error", at=failed_at)
                _set_receipt_stage(receipt, "audit", "error", at=failed_at)
                receipt["last_error"] = str(exc)[:1000]
                _save_cloud_state(state_path, state)
                failed_exports += 1
                first_error = first_error or exc
                continue
            completed_at = _now()
            receipt.pop("last_error", None)
            receipt["audit"] = compact_audit(audit)
            _set_receipt_stage(receipt, "processing", "complete", at=completed_at)
            _set_receipt_stage(receipt, "audit", "complete", at=completed_at)
            _record_sheet_stages(receipt, audit, at=completed_at)
            acknowledgement = {
                "key": record["key"],
                "sha256": receipt["sha256"],
                "audit": compact_audit(audit),
                "pipeline_receipt": compact_pipeline_receipt(receipt),
            }
            state["pending_acknowledgements"][record["key"]] = acknowledgement
            _set_receipt_stage(receipt, "acknowledgement", "pending", at=completed_at)
            _save_cloud_state(state_path, state)
            try:
                acknowledge_export(client, config, acknowledgement)
            except Exception as exc:
                _set_receipt_stage(receipt, "acknowledgement", "error", at=_now())
                schedule_retry(record)
                _save_cloud_state(state_path, state)
                failed_acks += 1
                first_error = first_error or exc
                continue
            retries.pop(_retry_key(config, record, since), None)
            receipt.pop("next_retry_at", None)
            _save_state(retry_state_path, retries)
            del state["pending_acknowledgements"][record["key"]]
            state["pending_export_keys"] = [
                key for key in state.get("pending_export_keys", []) if key != str(record["key"])
            ]
            _set_receipt_stage(receipt, "acknowledgement", "complete", at=_now())
            _save_cloud_state(state_path, state)
            processed.append({"key": record["key"], "staged_export": str(staged), "audit": compact_audit(audit)})

        deferred_exports = len(unaudited) - len(eligible)
        incomplete = bool(retries or failed_acks)
        state["last_error"] = "one or more exports await automatic retry" if incomplete else ""
        state["last_blocked_model_review"] = blocked
        if not incomplete:
            state["last_success_at"] = _now()
        _save_state(retry_state_path, retries)
        _save_cloud_state(state_path, state)
        if first_error is not None:
            raise first_error
        action = "processed" if processed else "unchanged_skip"
        if blocked:
            action = "processed_with_blocked_model_review" if processed else "blocked_model_review"
        elif incomplete and not processed:
            action = "retry_deferred"
        return {
            "ok": not incomplete,
            "action": action,
            "processed": processed,
            "blocked_exports": blocked,
            "pending_exports": max(0, len(records) - len(processed)),
            "deferred_exports": deferred_exports,
            "failed_exports": failed_exports,
            "failed_acknowledgements": failed_acks,
            "next_retry_at": min((str(value["next_retry_at"]) for value in retries.values() if value.get("next_retry_at")), default=None),
            "recovered_acknowledgements": recovered_acks,
            "recovered_cloud_receipts": recovered_cloud_receipts,
            "state_path": str(state_path),
        }
    except Exception as exc:
        state["last_error"] = str(exc)[:1000]
        _save_cloud_state(state_path, state)
        raise
    finally:
        if owns_client:
            client.close()


def run_once(
    config: ReceiverConfig,
    *,
    dest_dir: Path = LOCAL_CLOUD_EXPORT_DIR,
    state_path: Path = DEFAULT_STATE_PATH,
    since: str = DEFAULT_SINCE,
    max_bytes: int = DEFAULT_MAX_BYTES,
    max_exports: int = DEFAULT_MAX_EXPORTS,
    client: httpx.Client | None = None,
    retry_state_path: Path | None = None,
    force: bool = False,
) -> dict[str, Any]:
    lock_path = state_path.parent / "chat-export-pipeline.lock"
    with try_file_lock(lock_path) as acquired:
        if not acquired:
            return {
                "ok": True,
                "action": "skipped_concurrent_run",
                "processed": [],
                "blocked_exports": [],
                "pending_exports": 0,
                "recovered_acknowledgements": 0,
                "state_path": str(state_path),
            }
        return _run_once_unlocked(
            config,
            dest_dir=dest_dir,
            state_path=state_path,
            since=since,
            max_bytes=max_bytes,
            max_exports=max_exports,
            client=client,
            retry_state_path=retry_state_path,
            force=force,
        )


def probe(config: ReceiverConfig, *, max_bytes: int = DEFAULT_MAX_BYTES, client: httpx.Client | None = None) -> dict[str, Any]:
    owns_client = client is None
    if client is None:
        client = httpx.Client(timeout=httpx.Timeout(connect=15.0, read=30.0, write=15.0, pool=15.0), follow_redirects=False)
    try:
        try:
            health_response = client.get(f"{config.base_url}/health")
        except httpx.HTTPError as exc:
            raise CloudReceiverError("cloud receiver health probe failed") from exc
        health = _json(health_response, "health probe")
        if health.get("ok") is not True or health.get("r2_ready") is not True:
            raise CloudReceiverError("cloud receiver is not ready")
        records = pending_exports(client, config, max_bytes=max_bytes)
        receipts = completed_receipts(client, config)
        return {
            "ok": True,
            "action": "ready",
            "pending_exports": len(records),
            "completed_receipts": len(receipts),
        }
    finally:
        if owns_client:
            client.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Recover unaudited WhatsApp exports from the private Cloudflare receiver.")
    parser.add_argument("--receiver-url", help="Cloud receiver https origin. Defaults to CLOUD_EXPORT_RECEIVER_URL.")
    parser.add_argument("--pull-token", help="Cloud receiver pull token. Defaults to CLOUD_EXPORT_RECEIVER_PULL_TOKEN.")
    parser.add_argument("--dest-dir", default=str(LOCAL_CLOUD_EXPORT_DIR), help="Local directory for downloaded cloud exports.")
    parser.add_argument("--state-path", default=str(DEFAULT_STATE_PATH), help="State path for acknowledgement recovery.")
    parser.add_argument("--since", default=DEFAULT_SINCE, help=f"Audit cutoff timestamp. Default: {DEFAULT_SINCE}")
    parser.add_argument("--max-bytes", type=int, default=DEFAULT_MAX_BYTES, help="Reject exports larger than this many bytes.")
    parser.add_argument("--max-exports", type=int, default=DEFAULT_MAX_EXPORTS, help="Maximum cloud exports to process in one run.")
    parser.add_argument("--force", action="store_true", help="Retry pending exports immediately, bypassing automatic retry backoff.")
    action = parser.add_mutually_exclusive_group()
    action.add_argument(
        "--probe",
        action="store_true",
        help="Verify receiver health and authenticated listing without downloading exports.",
    )
    action.add_argument(
        "--certify-legacy-receipt",
        action="store_true",
        help=(
            "Explicitly rerun the full audit/Sheet pipeline for one legacy reconstructed receipt, "
            "verify it is absent from the authenticated pending inbox, and promote its local receipt."
        ),
    )
    parser.add_argument(
        "--receipt-key",
        help="Exact legacy receipt key to certify. With --certify-legacy-receipt, defaults to the saved latest receipt.",
    )
    args = parser.parse_args()

    if args.receipt_key and not args.certify_legacy_receipt:
        parser.error("--receipt-key requires --certify-legacy-receipt")

    config = receiver_config(args.receiver_url, args.pull_token)
    if config is None:
        print(json.dumps({"ok": True, "action": "not_configured"}, sort_keys=True))
        return
    if args.probe:
        result = probe(config, max_bytes=args.max_bytes)
    elif args.certify_legacy_receipt:
        result = certify_legacy_receipt(
            config,
            dest_dir=Path(args.dest_dir).expanduser(),
            state_path=Path(args.state_path).expanduser(),
            receipt_key=args.receipt_key,
            since=args.since,
            max_bytes=args.max_bytes,
        )
    else:
        result = run_once(
            config,
            dest_dir=Path(args.dest_dir).expanduser(),
            state_path=Path(args.state_path).expanduser(),
            since=args.since,
            max_bytes=args.max_bytes,
            max_exports=args.max_exports,
            force=args.force,
        )
    print(json.dumps(result, indent=2, sort_keys=True))
    if result.get("ok") is False:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
