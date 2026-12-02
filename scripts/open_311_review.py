"""Open one held, current complaint in the worker's signed-in, visible browser."""

import argparse
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from packages.local_env import load_local_env_file

load_local_env_file(ROOT / ".env")
from packages.nyc311 import handoff
from packages.nyc311.portal_worker import run_portal_filing_once
from packages.run_lock import try_file_lock


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("job", type=int)
    parser.add_argument("revision")
    args = parser.parse_args()
    with try_file_lock(handoff.directory() / f"visible-{args.job}.lock") as own:
        if not own:
            print("This review is already open.")
            return
        print(
            "Complete the city verification in the NYC311 window. The worker will submit and save the receipt.",
            flush=True,
        )
        result = run_portal_filing_once(
            headless=False,
            resume_human_job_id=args.job,
            resume_payload_sha256=args.revision,
            human_verification_timeout_seconds=900,
        )
        print(
            result.get("service_request_number")
            or result.get("state")
            or result.get("error")
            or "No current filing."
        )


if __name__ == "__main__":
    main()
