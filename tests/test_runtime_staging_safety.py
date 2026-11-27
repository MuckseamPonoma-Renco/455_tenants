import os
import subprocess
from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parents[1]


def test_runtime_staging_preserves_runtime_configuration_and_state():
    expected_excludes = {
        "--exclude '.env'",
        "--exclude '.venv/'",
        "--exclude 'secrets/'",
        "--exclude 'incoming/'",
        "--exclude 'whatsapp_capture/'",
    }
    for name in ("install_mac_launch_agents.sh", "install_chat_export_sync_launch_agent.sh"):
        script = (ROOT / "scripts" / name).read_text(encoding="utf-8")
        assert 'Missing runtime configuration: $RUNTIME_ROOT/.env' in script
        assert 'chmod 600 "$RUNTIME_ROOT/.env"' in script
        for expected in expected_excludes:
            assert expected in script


@pytest.mark.parametrize("cloud,icloud,expected", [(0, 0, 0), (7, 0, 7), (0, 9, 9), (7, 9, 9)])
def test_export_launcher_checks_both_inputs_and_reports_failure(tmp_path, cloud, icloud, expected):
    call_log = tmp_path / "calls.log"
    fake_python = tmp_path / "fake-python"
    fake_python.write_text(
        "#!/usr/bin/env bash\n"
        "set -euo pipefail\n"
        "printf '%s\\n' \"$1\" >> \"$CALL_LOG\"\n"
        "case \"$1\" in\n"
        "  *sync_cloud_chat_export_inbox.py) exit \"$CLOUD_STATUS\" ;;\n"
        "  *sync_chat_export_inbox.py) exit \"$ICLOUD_STATUS\" ;;\n"
        "  *) exit 8 ;;\n"
        "esac\n",
        encoding="utf-8",
    )
    fake_python.chmod(0o755)

    result = subprocess.run(
        [str(ROOT / "scripts" / "run_chat_export_inbox_sync.sh")],
        env={
            **os.environ,
            "CHAT_EXPORT_SYNC_PYTHON_BIN": str(fake_python),
            "CALL_LOG": str(call_log),
            "CLOUD_STATUS": str(cloud),
            "ICLOUD_STATUS": str(icloud),
        },
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == expected
    assert ("continuing with the iCloud fallback" in result.stderr) == bool(cloud)
    assert call_log.read_text(encoding="utf-8").splitlines() == [
        str(ROOT / "scripts" / "sync_cloud_chat_export_inbox.py"),
        str(ROOT / "scripts" / "sync_chat_export_inbox.py"),
    ]
