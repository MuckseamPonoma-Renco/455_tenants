from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from threading import Event

from packages.public_records import sync
from packages.public_records.nyc_open_data import TemporarySourceFailure, SocrataError
from scripts import run_automation_daemon as daemon


def test_partial_outage_retries_only_failed_queries_and_discovers_recovered_links(monkeypatch):
    lookup = Counter()
    specs = [("dob_now_elevator_applications", {"bbl": "1"}), ("dob_complaints", {"bin": "2"}),
             ("dob_now_electrical_applications", {"bin": "2"}), ("dob_now_elevator_safety_compliance", {"bbl": "1"})]
    monkeypatch.setattr(sync, "_query_specs", lambda: specs)

    def fetch(source, params, limit):
        lookup[source.key] += 1
        if source.key == "dob_now_elevator_applications":
            if lookup[source.key] == 1:
                raise TemporarySourceFailure("503")
            return [{"job_filing_number": "fixture-job"}]
        if source.key == "dob_now_electrical_applications":
            raise SocrataError("missing required field")
        if source.key == "dob_now_elevator_device_details":
            assert params == {"job_filing_number": "fixture-job"}
        return []

    monkeypatch.setattr(sync, "fetch_rows", fetch)
    batch = sync.fetch_public_record_rows()
    assert lookup == Counter(dob_now_elevator_applications=2, dob_complaints=1,
                             dob_now_electrical_applications=1, dob_now_elevator_safety_compliance=1,
                             dob_now_elevator_device_details=1)
    assert batch.source_results["dob_now_elevator_device_details"]["complete"]
    assert not batch.source_results["dob_now_electrical_applications"]["complete"]
    assert batch.source_results["dob_now_elevator_applications"]["source_errors"] == 0


def test_slow_official_reads_do_not_hold_the_automation_loop_or_start_duplicate_fetches(monkeypatch):
    started, release = Event(), Event()
    rows = []
    commits = []
    def slow():
        started.set()
        assert release.wait(5)
        return rows
    def publish(*, fetched_rows):
        assert fetched_rows is rows
        commits.append(fetched_rows)
        return {"ok": False, "source_errors": 1}

    monkeypatch.setattr(daemon, "fetch_public_record_rows", slow)
    monkeypatch.setattr(daemon, "resync_replacement_watchdog", publish)
    monkeypatch.setattr(daemon, "update_watchdog_status", lambda **kw: None)
    monkeypatch.setattr(daemon, "_write_automation_status", lambda **kw: None)
    monkeypatch.setattr(daemon, "_record_audit_event", lambda *args: None)
    with ThreadPoolExecutor(max_workers=1) as executor:
        args = dict(poll_seconds=60, interval_seconds=21600)
        pending, result = daemon._poll_watchdog(executor, None, **args)
        assert started.wait(2) and result is None
        assert daemon._poll_watchdog(executor, pending, **args) == (pending, None)
        assert not commits
        release.set()
        pending.result(timeout=5)
        next_pending, result = daemon._poll_watchdog(executor, pending, **args)
        assert next_pending is None and result["source_errors"] == 1 and commits == [rows]
        assert daemon._watchdog_next_delay(result, 21600) == 300
