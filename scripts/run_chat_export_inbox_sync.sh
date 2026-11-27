#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PYTHON_BIN="${CHAT_EXPORT_SYNC_PYTHON_BIN:-$REPO_ROOT/.venv/bin/python}"

if [[ ! -x "$PYTHON_BIN" ]]; then
  PYTHON_BIN="$(command -v python3)"
fi

cd "$REPO_ROOT"
cloud_status=0
"$PYTHON_BIN" "$REPO_ROOT/scripts/sync_cloud_chat_export_inbox.py" || cloud_status=$?
if (( cloud_status != 0 )); then
  echo "Cloud export recovery failed; continuing with the iCloud fallback." >&2
fi
"$PYTHON_BIN" "$REPO_ROOT/scripts/sync_chat_export_inbox.py" "$@"
exit "$cloud_status"
