"""Prepare one explicitly requested historical complaint without retrying its old jobs."""

import argparse
import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from packages.local_env import load_local_env_file

load_local_env_file(ROOT / ".env")
from packages.db import get_session
from packages.nyc311 import handoff_alerts, owner_history


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--day",
        required=True,
        help="New York date of the selected observations, YYYY-MM-DD",
    )
    parser.add_argument(
        "--message",
        action="append",
        required=True,
        help="Exact reviewed message ID; repeat for every source",
    )
    parser.add_argument(
        "--source-job",
        type=int,
        action="append",
        required=True,
        help="Original verified pre-submission job ID",
    )
    parser.add_argument(
        "--description-file",
        type=Path,
        required=True,
        help="Exact owner-requested city text",
    )
    parser.add_argument(
        "--prepare-and-notify",
        action="store_true",
        help="Reserve this source group for owner review and alert the paired phone",
    )
    parser.add_argument(
        "--renew-expired",
        action="store_true",
        help="Reauthorize the same expired, never-claimed handoff after a fresh owner request",
    )
    args = parser.parse_args()
    description = args.description_file.read_text().strip()
    with get_session() as session:
        job = owner_history.prepare(
            session,
            args.day,
            args.message,
            args.source_job,
            description,
            time.time(),
            preview=not args.prepare_and_notify,
            renew_expired=args.renew_expired,
        )
        payload = json.loads(job.payload_json)
        result = {
            "job_id": job.job_id,
            "state": job.state,
            "observed": payload["incident"]["start_ts"],
            "source_count": len(payload["owner_history"]["sources"]),
            "city_submitted": job.state == "submitted",
        }
        if args.prepare_and_notify:
            session.commit()
    if args.prepare_and_notify and result["state"] == owner_history.READY:
        result["notice"] = handoff_alerts.dispatch()
    print(json.dumps(result))


if __name__ == "__main__":
    main()
