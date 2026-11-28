from datetime import datetime, timedelta, timezone
import hashlib
import json

import pytest

from packages.automation_status import write_automation_status
from packages.db import FilingJob, RawMessage, ServiceRequestCase, get_session
from packages.nyc311 import filing_health, form_contract, reconciliation_review as reviews


def add_job(session, key, *, state="submission_unknown", minutes_ago=60):
    stamp = (datetime.now(timezone.utc) - timedelta(minutes=minutes_ago)).isoformat()
    raw = RawMessage(message_id=key, text="Private fixture report", sender_hash="fixture", ts_iso=stamp,
                     chat_name="Test group", source="whatsapp_web")
    job = FilingJob(dedupe_key=key, state=state, attempts=1, filing_channel="portal_playwright",
                    notes="a private operator-only fence", claimed_at=stamp, updated_at=stamp,
                    created_at=stamp, payload_json=json.dumps({"incident": {"proof_refs": key}}))
    session.add_all([raw, job])
    session.flush()
    return job


def store_evidence(job, directory, record):
    data = json.dumps(record).encode()
    digest = hashlib.sha256(data).hexdigest()
    evidence = directory / "evidence" / (digest + ".json")
    evidence.parent.mkdir(exist_ok=True)
    evidence.write_bytes(data)
    (directory / f"{job.job_id}.json").write_text(json.dumps({"version": 1, "evidence_sha256": digest}))
    return evidence


def review(session, job, directory):
    artifact = b'{"provider":"fixture","receipt_found":false}'
    artifact_sha = hashlib.sha256(artifact).hexdigest()
    (directory / "evidence").mkdir(exist_ok=True)
    (directory / "evidence" / f"{artifact_sha}.json").write_bytes(artifact)
    record = {"outcome": "unconfirmed_no_retry", "job_id": job.job_id,
              "reviewed_at": datetime.now(timezone.utc).isoformat(), "reviewer": "Fixture operator",
              "attempt_sha256": reviews.attempt_digest(session, job),
              "checks": [{"source": "Original confirmation", "finding": "No city number was recorded.",
                          "artifact_sha256": artifact_sha}]}
    assert record["attempt_sha256"]
    return store_evidence(job, directory, record), record


@pytest.fixture
def review_dir(tmp_path, monkeypatch):
    monkeypatch.setenv("NYC311_RECONCILIATION_DIR", str(tmp_path))
    monkeypatch.setenv("CLAIM_STALE_MINUTES", "30")
    form_contract.save({"state": "entry_verified", "reason": "fixture", "form": form_contract.NEW_FORM})
    return tmp_path


def assessed(session):
    filing_health.snapshot(session)
    return filing_health.public_status()


def test_reviewer_acknowledgement_preserves_uncertainty_and_a_new_unknown_still_alerts(client, review_dir):
    with get_session() as session:
        first = add_job(session, "source-first")
        second = add_job(session, "source-second")
        assert assessed(session)["unreviewed_reconciliation"] == 2
        review(session, first, review_dir)
        review(session, second, review_dir)
        session.commit()
        before = assessed(session)
        assert before["state"] == "reviewed_unconfirmed" and not before["has_error"]
        assert before["awaiting_reconciliation"] == before["reviewed_unconfirmed"] == 2
        assert before["unreviewed_reconciliation"] == 0
        assert "private operator" not in json.dumps(before) and "source-first" not in json.dumps(before)
        assert session.query(ServiceRequestCase).count() == 0
        assert first.state == second.state == "submission_unknown" and first.attempts == second.attempts == 1
        summary = client.get("/api/summary", headers={"Authorization": "Bearer test-token"}).json()
        assert summary["metrics"]["filing_jobs_reviewed_unconfirmed"] == 2
        assert any(a["code"] == "311_reviewed_unconfirmed" for a in summary["alerts"])
        assert all(a["code"] != "311_submission_unknown" for a in summary["alerts"])
        first.state = "submitted"
        session.add(ServiceRequestCase(service_request_number="fixture-receipt", filing_job_id=first.job_id))
        add_job(session, "source-third")
        after = assessed(session)
        assert after["awaiting_reconciliation"] == 2
        assert after["unreviewed_reconciliation"] == after["reviewed_unconfirmed"] == 1
        assert after["has_error"] and after["state"] == "reconciliation_required"


@pytest.mark.parametrize("change", [
    "source_changed", "source_missing", "payload_changed", "attempt_changed", "receipt_attached",
    "review_missing", "evidence_missing", "evidence_tampered", "underlying_artifact_tampered",
    "wrong_attempt", "wrong_outcome", "future", "no_checks",
])
def test_review_fails_closed_for_drifted_or_unverifiable_attempt(client, review_dir, change):
    with get_session() as session:
        job = add_job(session, "src")
        evidence, original = review(session, job, review_dir)
        if change == "source_changed":
            session.get(RawMessage, "src").text += " edited"
        elif change == "source_missing":
            session.delete(session.get(RawMessage, "src"))
        elif change == "payload_changed":
            job.payload_json = json.dumps({"incident": {"proof_refs": "src"}, "description": "changed"})
        elif change == "attempt_changed":
            job.attempts += 1
        elif change == "receipt_attached":
            session.add(ServiceRequestCase(service_request_number="fixture-receipt", filing_job_id=job.job_id))
        elif change == "review_missing":
            (review_dir / f"{job.job_id}.json").unlink()
        elif change == "evidence_missing":
            evidence.unlink()
        elif change == "evidence_tampered":
            evidence.write_bytes(evidence.read_bytes() + b" ")
        elif change == "underlying_artifact_tampered":
            (review_dir / "evidence" / (original["checks"][0]["artifact_sha256"] + ".json")).write_bytes(b"{}")
        else:
            updates = {"wrong_attempt":{"attempt_sha256":"a"*64}, "wrong_outcome":{"outcome":"submitted"},
                       "future":{"reviewed_at":"2099-01-01T00:00:00+00:00"}, "no_checks":{"checks":[]}}
            store_evidence(job, review_dir, {**original, **updates[change]})
        session.flush()
        state = assessed(session)
        assert state["has_error"] and state["unreviewed_reconciliation"] == 1
        assert state["reviewed_unconfirmed"] == 0 and job.state == "submission_unknown"


def test_fresh_submitting_is_in_progress_and_stale_submitting_always_requires_reconciliation(client, review_dir):
    with get_session() as session:
        job = add_job(session, "src", state="submitting", minutes_ago=1)
        state = assessed(session)
        assert state["submitting_in_progress"] == 1 and not state["has_error"]
        job.updated_at = (datetime.now(timezone.utc) - timedelta(minutes=35)).isoformat()
        state = assessed(session)
        assert state["submitting_in_progress"] == 0
        assert state["has_error"] and state["unreviewed_reconciliation"] == 1


def test_legacy_or_inconsistent_filing_snapshot_never_assumes_unknowns_were_reviewed(client, review_dir):
    write_automation_status(filing_health._path(), awaiting_reconciliation=2)
    assert filing_health.public_status()["unreviewed_reconciliation"] == 2
    write_automation_status(filing_health._path(), reviewed_unconfirmed=3)
    assert filing_health.public_status()["state"] == "unverified"


def test_other_failures_and_missing_or_expired_receipts_override_a_reviewed_hold(client, review_dir):
    with get_session() as session:
        job = add_job(session, "reviewed")
        review(session, job, review_dir)
        add_job(session, "recent-failure", state="failed")
        state = assessed(session)
    assert state["has_error"] and state["state"] == "filing_needs_attention" and state["reviewed_unconfirmed"] == 1
    path = filing_health._path()
    data = json.loads(path.read_text())
    data.update(failed=0, updated_at=(datetime.now(timezone.utc) - timedelta(days=1)).isoformat())
    path.write_text(json.dumps(data))
    assert filing_health.public_status()["state"] == "unverified"
    path.unlink()
    assert filing_health.public_status()["has_error"]
