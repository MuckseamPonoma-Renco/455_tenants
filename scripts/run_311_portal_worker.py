from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from packages.local_env import load_local_env_file

load_local_env_file()

from packages.nyc311.portal import lookup_service_request_status, sign_in_interactively
from packages.nyc311.portal_worker import run_portal_filing_once, release_verified_sign_in_holds
from packages.nyc311.session_health import check_saved_session


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the NYC311 portal Playwright worker once or look up an SR.")
    parser.add_argument("--check-form", action="store_true", help="Read the empty elevator form without login, input, Next, or final submission.")
    parser.add_argument("--rehearse-form", action="store_true", help="Exercise the public What controls in an isolated anonymous browser with synthetic input. Uses the city’s static pages offline through Review.")
    parser.add_argument("--review-job", type=int, metavar="JOB_ID", help="Open one eligible current job through real signed-in Review. Closes before Submit and never changes queue state.")
    parser.add_argument("--headful", action="store_true", help="Show the browser instead of running headless.")
    parser.add_argument("--lookup", metavar="SR_NUMBER", help="Look up a single NYC311 service request in the portal.")
    parser.add_argument("--skip-lookup", action="store_true", help="Skip portal status lookup after a new submission.")
    parser.add_argument("--sign-in", action="store_true", help="Open a visible NYC.ID sign-in and save an owner-only local app session; never files a complaint.")
    parser.add_argument("--check-session", action="store_true", help="Verify and retain a valid saved login without opening a complaint.")
    parser.add_argument("--resume-human-job", type=int, help="Resume exactly one job held for human verification; uncertain submissions cannot be resumed.")
    parser.add_argument("--human-verification-wait-seconds", type=int, default=0, help="Wait up to 900 seconds for the user to solve a visible challenge; requires --headful.")
    args = parser.parse_args()

    load_local_env_file()
    if args.check_form or args.rehearse_form or args.review_job is not None:
        if sum((args.check_form, args.rehearse_form, args.review_job is not None)) != 1 or args.sign_in or args.check_session or args.lookup or args.resume_human_job is not None:
            parser.error("--check-form cannot be combined with other actions")
        from packages.nyc311 import form_contract
        if args.review_job is not None:
            from packages.db import get_session
            from packages.nyc311.planner import assisted_preview_payload
            with get_session() as session:
                try:
                    payload = assisted_preview_payload(session, args.review_job)
                except ValueError as exc:
                    parser.error(str(exc))
            from packages.nyc311.portal import submit_elevator_complaint
            result = submit_elevator_complaint(payload, headless=True, submit_live=False)
            print(json.dumps({"review_seen": True, "authenticated": result.login_used,
                              "review_evidence": result.review_screenshot_path, "submitted": False}, indent=2))
            return
        if args.rehearse_form:
            from scripts.rehearse_311_form import run as rehearse
            print(json.dumps(rehearse(), indent=2))
            return
        result = form_contract.probe()
        print(json.dumps({**result, "revision": form_contract.ADAPTER_REVISION}))
        if result["state"] != "entry_verified":
            raise SystemExit(1)
        return
    if args.check_session:
        if args.sign_in or args.lookup or args.resume_human_job is not None:
            parser.error("--check-session cannot be combined with other actions")
        result = check_saved_session()
        print(json.dumps(result, indent=2))
        if result.get("has_error"):
            raise SystemExit(1)
        return
    if args.sign_in:
        if args.lookup or args.resume_human_job is not None:
            parser.error("--sign-in cannot be combined with filing or lookup")
        result = sign_in_interactively(wait_seconds=args.human_verification_wait_seconds or 300)
        if result.get("authenticated"):
            result["sign_in_holds_released"] = release_verified_sign_in_holds()
        print(json.dumps(result, indent=2))
        return
    if args.lookup:
        result = lookup_service_request_status(args.lookup, headless=not args.headful)
        print(json.dumps(result.__dict__, indent=2, ensure_ascii=False))
        return

    if (args.resume_human_job is not None or args.human_verification_wait_seconds) and not args.headful:
        parser.error("Human verification requires --headful")
    result = run_portal_filing_once(headless=not args.headful, verify_lookup=not args.skip_lookup,
                                   resume_human_job_id=args.resume_human_job,
                                   human_verification_timeout_seconds=args.human_verification_wait_seconds)
    print(json.dumps(result, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
