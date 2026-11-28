#!/usr/bin/env python3
"""Validate the non-sensitive operational fields published by /health."""

from __future__ import annotations

import argparse
import datetime as dt
import json
import sys
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

# Both modules are stdlib-only, so the scheduled check needs no app dependency install.
from packages.automation_status import watchdog_max_age_seconds, watchdog_source_receipts_complete

ACTIVE_CHAT_EXPORT_STATES = {
    'ready',
    'no_export',
    'waiting_for_download',
    'discovered',
    'processing',
    'pending_cloud_exports',
    'sheet_sync_pending',
    'sheet_readback_pending',
    'pending_acknowledgement',
}


def _parse_timestamp(value: Any) -> dt.datetime | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        parsed = dt.datetime.fromisoformat(value.replace('Z', '+00:00'))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return None
    return parsed.astimezone(dt.UTC)


def _age_seconds(value: Any, now: dt.datetime) -> int | None:
    parsed = _parse_timestamp(value)
    if parsed is None:
        return None
    return max(0, int((now - parsed).total_seconds()))


def validate_health(
    payload: Any,
    *,
    now: dt.datetime,
    max_capture_age_seconds: int,
    max_automation_age_seconds: int,
    max_import_age_seconds: int,
    require_cloud_export_receiver: bool = False,
    allow_blocked_model_review: bool = False,
    max_watchdog_age_seconds: int | None = None,
) -> tuple[list[str], dict[str, Any]]:
    failures: list[str] = []
    details: dict[str, Any] = {}
    if not isinstance(payload, dict):
        return ['health response was not a JSON object'], details

    if payload.get('ok') is not True:
        failures.append('health endpoint did not report ok=true')
    quality=payload.get('source_quality') or {}
    if quality.get('source_observations_required') is True:
        if quality.get('has_error') is True or quality.get('source_truth_ok') is not True or quality.get('sheet_readback_ok') is not True or quality.get('unreviewed_sources',0):
            failures.append('Tenant message publication is incomplete or unverified')
    provider=payload.get('model_provider') or {}
    if provider.get('has_error') is True:
        failures.append('Message interpretation provider is blocked: '+str(provider.get('cause','unknown')))
    if payload.get('database_configured') is not True:
        failures.append('database is not configured')
    database_not_checked = (
        payload.get('database_check') == 'not_requested'
        and 'database_ready' in payload
        and payload['database_ready'] is None
    )
    details['database_check'] = 'not_requested' if database_not_checked else 'performed'
    if payload.get('database_ready') is not True and not database_not_checked:
        failures.append('database is not reachable')
    if payload.get('sheets_disabled') is True or payload.get('sheets_configured') is not True:
        failures.append('Google Sheets sync is not configured and enabled')

    session = payload.get('nyc311_session')
    if payload.get('auto_file_enabled') is True:
        if not isinstance(session, dict):
            failures.append('NYC311 session health is missing')
        elif session.get('configured') is True:
            details['nyc311_session_state'] = session.get('state')
            if session.get('state') != 'ready' or session.get('has_error') is not False:
                failures.append('NYC311 session requires attention: ' + str(session.get('state', 'unknown')))

        filing = payload.get('nyc311_filing') or {}
        details['nyc311_filing_state'] = filing.get('state', 'missing')
        details['nyc311_awaiting_reconciliation'] = filing.get('awaiting_reconciliation')
        details['nyc311_reviewed_unconfirmed'] = filing.get('reviewed_unconfirmed')
        details['nyc311_unreviewed_reconciliation'] = filing.get('unreviewed_reconciliation')
        if filing.get('has_error') is not False:
            failures.append('NYC311 filing needs attention: ' + str(filing.get('state', 'missing')))

    storage = payload.get('storage')
    if not isinstance(storage, dict):
        failures.append('host storage health is missing')
    else:
        storage_state = storage.get('state')
        details['storage_state'] = storage_state
        if storage_state != 'ready' or storage.get('low_disk') is not False:
            failures.append(f"host storage is {storage_state or 'unknown'}")

    automation = payload.get('automation')
    if not isinstance(automation, dict):
        failures.append('automation health is missing')
    else:
        automation_state = automation.get('state')
        if automation_state not in {'ready', 'starting', 'working'}:
            failures.append(f"automation is {automation_state or 'unknown'}")
        if automation.get('has_error') is True:
            failures.append('automation has an error')
        automation_age = _age_seconds(automation.get('last_cycle_at'), now)
        details['automation_age_seconds'] = automation_age
        if automation_age is None:
            failures.append('automation has no valid last_cycle_at timestamp')
        elif automation_age > max_automation_age_seconds:
            failures.append(f'automation is stale ({automation_age}s old)')

    watchdog = payload.get('watchdog')
    maximum_watchdog_age = max_watchdog_age_seconds if max_watchdog_age_seconds is not None else watchdog_max_age_seconds()
    details['watchdog_max_age_seconds'] = maximum_watchdog_age
    if not isinstance(watchdog, dict):
        failures.append('watchdog health is missing')
    else:
        state = watchdog.get('state')
        details['watchdog_state'] = state
        interval = watchdog.get('interval_seconds')
        if not isinstance(interval, int) or interval <= 0:
            failures.append('watchdog sync cadence is missing or disabled')
        else:
            maximum_watchdog_age = min(maximum_watchdog_age, watchdog_max_age_seconds(interval))
            details['watchdog_max_age_seconds'] = maximum_watchdog_age
        if state not in {'ready', 'working'}:
            failures.append(f"watchdog is {state or 'unknown'}")
        if watchdog.get('has_error') is not False:
            failures.append('watchdog success has not been confirmed')
        if watchdog.get('source_errors') != 0:
            failures.append('watchdog has failed or unverified source queries')
        if watchdog.get('sheet_errors') != 0 or watchdog.get('sheet_readback_ok') is not True:
            failures.append('watchdog has failed or unverified Sheet sync')
        checked_at = _parse_timestamp(watchdog.get('last_success_at'))
        age = (now - checked_at).total_seconds() if checked_at else None
        details['watchdog_age_seconds'] = int(age) if age is not None else None
        if age is None:
            failures.append('watchdog has no valid last_success_at timestamp')
        elif age < 0:
            failures.append('watchdog last_success_at is in the future')
        elif age > maximum_watchdog_age:
            failures.append(f'watchdog is stale ({int(age)}s old)')
        sources = watchdog.get('sources')
        details['watchdog_source_count'] = len(sources) if isinstance(sources, list) else 0
        if not watchdog_source_receipts_complete(sources, now=now, max_age_seconds=maximum_watchdog_age):
            failures.append('watchdog per-source completion evidence is incomplete, failed, or stale')

    nyc311_status = payload.get('nyc311_status')
    if isinstance(nyc311_status, dict):
        details['nyc311_status'] = nyc311_status.get('state')
        if nyc311_status.get('state') != 'ready' or nyc311_status.get('has_error') is not False:
            failures.append('NYC311 status verification is not ready')

    capture = payload.get('whatsapp_capture')
    if not isinstance(capture, dict):
        failures.append('WhatsApp capture health is missing')
    else:
        if capture.get('state') != 'ready' or capture.get('login_required') is not False:
            failures.append('WhatsApp capture is not ready')
        if capture.get('has_error') is True:
            failures.append('WhatsApp capture has an error')
        capture_age = _age_seconds(capture.get('last_cycle_at'), now)
        details['whatsapp_capture_age_seconds'] = capture_age
        if capture_age is None:
            failures.append('WhatsApp capture has no valid last_cycle_at timestamp')
        elif capture_age > max_capture_age_seconds:
            failures.append(f'WhatsApp capture is stale ({capture_age}s old)')

    sync = payload.get('chat_export_sync')
    if not isinstance(sync, dict):
        failures.append('chat export sync health is missing')
    else:
        sync_state = sync.get('state')
        quota_blocked = allow_blocked_model_review and sync_state == 'blocked_model_review'
        if sync_state not in ACTIVE_CHAT_EXPORT_STATES and not quota_blocked:
            failures.append(f"chat export sync is {sync_state or 'unknown'}")
        if sync.get('has_error') is True and not quota_blocked:
            failures.append('chat export sync has an error')
        if quota_blocked:
            details['chat_export_sync_warning'] = 'blocked_model_review'
        elif sync_state in ACTIVE_CHAT_EXPORT_STATES - {'ready', 'no_export', 'waiting_for_download'}:
            details['chat_export_sync_warning'] = 'pipeline_in_progress'
        import_age = _age_seconds(sync.get('last_checked_at'), now)
        details['chat_export_sync_age_seconds'] = import_age
        if import_age is None:
            failures.append('chat export sync has no valid last_checked_at timestamp')
        elif import_age > max_import_age_seconds:
            failures.append(f'chat export sync is stale ({import_age}s old)')
        latest_export = sync.get('latest_export')
        if isinstance(latest_export, dict):
            details['chat_export_latest_source'] = latest_export.get('source')
            details['chat_export_latest_status'] = latest_export.get('status')
            stages = latest_export.get('stages')
            if isinstance(stages, dict):
                details['chat_export_latest_stages'] = {
                    str(name): str(state)
                    for name, state in stages.items()
                    if isinstance(name, str) and isinstance(state, str)
                }

    cloud_receiver = payload.get('cloud_export_receiver')
    if isinstance(cloud_receiver, dict):
        receiver_state = cloud_receiver.get('state')
        receiver_configured = cloud_receiver.get('configured') is True
        details['cloud_export_receiver_state'] = receiver_state
        details['cloud_export_receiver_configured'] = receiver_configured
        if require_cloud_export_receiver and not receiver_configured:
            failures.append(f"cloud export receiver is {receiver_state or 'not_configured'}")
    elif require_cloud_export_receiver:
        failures.append('cloud export receiver health is missing')

    return failures, details


def fetch_health(url: str, timeout_seconds: int) -> dict[str, Any]:
    request = urllib.request.Request(url, headers={'Accept': 'application/json', 'User-Agent': 'tenant-issue-os-healthcheck/1'})
    with urllib.request.urlopen(request, timeout=timeout_seconds) as response:
        if response.status != 200:
            raise RuntimeError(f'health endpoint returned HTTP {response.status}')
        payload = json.load(response)
    if not isinstance(payload, dict):
        raise RuntimeError('health endpoint returned a non-object JSON value')
    return payload


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--url', required=True, help='Public /health URL to validate.')
    parser.add_argument('--timeout-seconds', type=int, default=20)
    parser.add_argument('--max-capture-age-seconds', type=int, default=600)
    parser.add_argument('--max-automation-age-seconds', type=int, default=1200)
    parser.add_argument('--max-import-age-seconds', type=int, default=3600)
    parser.add_argument('--max-watchdog-age-seconds', type=int, default=None,
                        help='Official-source freshness; defaults to six hours plus 30 minutes grace, independently of heartbeat age.')
    parser.add_argument('--require-cloud-export-receiver', action='store_true')
    parser.add_argument(
        '--allow-blocked-model-review',
        action='store_true',
        help='Treat a known paid-model quota block as a warning while still failing on stale or broken services.',
    )
    args = parser.parse_args()

    try:
        payload = fetch_health(args.url, max(1, args.timeout_seconds))
        failures, details = validate_health(
            payload,
            now=dt.datetime.now(dt.timezone.utc),
            max_capture_age_seconds=max(1, args.max_capture_age_seconds),
            max_automation_age_seconds=max(1, args.max_automation_age_seconds),
            max_import_age_seconds=max(1, args.max_import_age_seconds),
            require_cloud_export_receiver=args.require_cloud_export_receiver,
            allow_blocked_model_review=args.allow_blocked_model_review,
            max_watchdog_age_seconds=max(1, args.max_watchdog_age_seconds) if args.max_watchdog_age_seconds is not None else None,
        )
    except (OSError, RuntimeError, urllib.error.URLError, json.JSONDecodeError) as exc:
        print(json.dumps({'ok': False, 'failures': [str(exc)]}, sort_keys=True))
        return 1

    print(json.dumps({'ok': not failures, 'failures': failures, **details}, sort_keys=True))
    return 0 if not failures else 1


if __name__ == '__main__':
    raise SystemExit(main())
