from datetime import datetime, timedelta, timezone

import pytest

from packages.db import FilingJob, Incident, ServiceRequestCase, get_session
from packages.nyc311 import portal_worker
from packages.nyc311.drafts import build_filing_draft
from packages.nyc311.planner import claim_next_job, ensure_filing_job_for_incident
from packages.nyc311.portal import PortalHumanVerificationRequired, PortalSubmissionCancelled, PortalSubmissionResult, PortalSubmissionUncertain


def test_captcha_wait_is_visible_and_never_automatically_reclaimed(client, monkeypatch):
    job_id = _seed_job()
    def challenge(_payload, *, before_submit, **kwargs):
        # The portal detects this before calling the durable final-click fence.
        with get_session() as session:
            assert session.get(FilingJob, job_id).state == "claimed"
        raise PortalHumanVerificationRequired(evidence_path="/private/review.png")
    monkeypatch.setattr(portal_worker, "submit_elevator_complaint", challenge)
    result = portal_worker.run_portal_filing_once(verify_lookup=False)
    assert result["human_verification_required"] is True
    with get_session() as session:
        job = session.get(FilingJob, job_id)
        assert job.state == "awaiting_human_verification"
        assert "no final submission click" in job.notes
        assert "review=/private/review.png" in job.notes
        assert session.query(ServiceRequestCase).count() == 0
        assert claim_next_job(session)[0] is None


@pytest.mark.parametrize("state", ["submitting", "submission_unknown", "submitted"])
def test_human_resume_cannot_reopen_uncertain_or_completed_jobs(client, monkeypatch, state):
    job_id = _seed_job()
    with get_session() as session:
        session.get(FilingJob, job_id).state = state
        session.commit()
    monkeypatch.setattr(portal_worker, "submit_elevator_complaint", lambda *a, **k: pytest.fail("Must not open portal"))
    result = portal_worker.run_portal_filing_once(headless=False, resume_human_job_id=job_id,
                                                human_verification_timeout_seconds=300)
    assert result["error"] == "job_not_awaiting_human_verification"
    with get_session() as session:
        assert session.get(FilingJob, job_id).state == state


def test_explicit_human_resume_revalidates_and_persists_one_receipt(client, monkeypatch):
    job_id = _seed_job()
    with get_session() as session:
        session.get(FilingJob, job_id).state = "awaiting_human_verification"
        session.commit()
    def submit(_payload, *, before_submit, headless, human_verification_timeout_seconds, **kwargs):
        assert headless is False
        assert human_verification_timeout_seconds == 300
        assert before_submit() is True
        return _receipt()
    monkeypatch.setattr(portal_worker, "submit_elevator_complaint", submit)
    result = portal_worker.run_portal_filing_once(headless=False, verify_lookup=False,
        resume_human_job_id=job_id, human_verification_timeout_seconds=300)
    assert result["ok"] is True
    with get_session() as session:
        assert session.get(FilingJob, job_id).state == "submitted"
        assert session.query(ServiceRequestCase).count() == 1


@pytest.mark.parametrize("receipt_returned", [True, False])
def test_repeated_human_wait_uses_one_claim_until_final_click(client, monkeypatch, receipt_returned):
    job_id = _seed_job()
    monkeypatch.setenv("AUTO_FILE_MAX_PORTAL_ATTEMPTS", "3")
    with get_session() as session:
        session.get(FilingJob, job_id).attempts = 2  # Earlier actual portal failures.
        session.commit()

    visits = []
    clicks = []
    def visit(_payload, *, headless, before_submit, **kwargs):
        visits.append(headless)
        if len(visits) < 4:
            raise PortalHumanVerificationRequired(reason="captcha")
        assert before_submit()
        with get_session() as session:
            assert session.get(FilingJob, job_id).state == "submitting"
        clicks.append(job_id)
        if receipt_returned:
            return _receipt()
        raise PortalSubmissionUncertain("No numbered receipt")

    monkeypatch.setattr(portal_worker, "submit_elevator_complaint", visit)
    resume = dict(headless=False, resume_human_job_id=job_id,
                  human_verification_timeout_seconds=300, verify_lookup=False)
    for options in ({"verify_lookup": False}, resume, resume):
        result = portal_worker.run_portal_filing_once(**options)
        assert result["state"] == "awaiting_human_verification"
        assert portal_worker.run_portal_filing_once(verify_lookup=False)["job"] is None
        with get_session() as session:
            assert session.get(FilingJob, job_id).attempts == 3
            assert session.query(ServiceRequestCase).count() == 0
        assert not clicks
    portal_worker.run_portal_filing_once(**resume)
    assert visits == [True, False, False, False] and clicks == [job_id]
    with get_session() as session:
        job = session.get(FilingJob, job_id)
        assert job.state == ("submitted" if receipt_returned else "submission_unknown")
        assert job.attempts == 3
        assert session.query(ServiceRequestCase).count() == int(receipt_returned)
    assert portal_worker.run_portal_filing_once(**resume)["error"] == "job_not_awaiting_human_verification"
    assert portal_worker.run_portal_filing_once(verify_lookup=False)["job"] is None
    assert clicks == [job_id]


def test_deferred_human_resume_does_not_spend_or_refund_a_claim(client, monkeypatch):
    job_id = _seed_job()
    with get_session() as session:
        job = session.get(FilingJob, job_id)
        job.state, job.attempts, job.last_error = "awaiting_human_verification", 3, "Human verification needed"
        session.commit()

    def queue_busy(session, **scope):
        job = session.get(FilingJob, job_id)
        assert (job.state, job.attempts) == ("pending", 2)
        return None, 0

    monkeypatch.setattr(portal_worker, "claim_next_job", queue_busy)
    result = portal_worker.run_portal_filing_once(headless=False, resume_human_job_id=job_id,
                                                  human_verification_timeout_seconds=300)
    assert result["error"] == "human_verification_resume_deferred"
    with get_session() as session:
        job = session.get(FilingJob, job_id)
        assert (job.state, job.attempts, job.last_error) == ("awaiting_human_verification", 3, "Human verification needed")


@pytest.mark.parametrize("notes,completed", [("final submit armed", None), ("", "2026-11-01T00:00:00Z")])
def test_inconsistent_human_hold_does_not_refund_or_rearm(client, monkeypatch, notes, completed):
    job_id = _seed_job()
    with get_session() as session:
        job = session.get(FilingJob, job_id)
        job.state, job.notes, job.completed_at, job.attempts = "awaiting_human_verification", notes, completed, 3
        session.commit()
    monkeypatch.setattr(portal_worker, "submit_elevator_complaint", lambda *a, **kw: pytest.fail("Unexpected portal visit"))
    result = portal_worker.run_portal_filing_once(headless=False, resume_human_job_id=job_id,
                                                  human_verification_timeout_seconds=300)
    assert result["error"] == "job_not_awaiting_human_verification"
    with get_session() as session:
        job = session.get(FilingJob, job_id)
        assert (job.state, job.attempts, job.completed_at, job.notes) == ("awaiting_human_verification", 3, completed, notes)


def test_uncertain_submission_retains_post_click_evidence(client, monkeypatch):
    job_id = _seed_job()
    def submit(_payload, *, before_submit, **kwargs):
        assert before_submit()
        raise PortalSubmissionUncertain("No receipt", evidence_path="/private/outcome.png")
    monkeypatch.setattr(portal_worker, "submit_elevator_complaint", submit)
    portal_worker.run_portal_filing_once(verify_lookup=False)
    with get_session() as session:
        job = session.get(FilingJob, job_id)
        assert job.state == "submission_unknown"
        assert "outcome_evidence=/private/outcome.png" in job.notes


def _seed_job():
    now = datetime.now(timezone.utc)
    with get_session() as session:
        incident = Incident(
            incident_id="lifecycle-elevator", category="elevator", asset="elevator_south",
            severity=4, status="open", start_ts=now.isoformat(),
            start_ts_epoch=int(now.timestamp()), last_ts_epoch=int(now.timestamp()),
            title="South elevator outage", summary="South elevator not working.",
            proof_refs="", report_count=1, witness_count=1, confidence=80, needs_review=False,
            updated_at=now.isoformat(),
        )
        session.add(incident)
        session.flush()
        job = ensure_filing_job_for_incident(session, incident)
        session.commit()
        return job.job_id


def _receipt():
    return PortalSubmissionResult(
        service_request_number="311-77778888", confirmation_text="Confirmation 311-77778888",
        final_url="https://portal.311.nyc.gov/confirmation", address_id="address-id",
        address_text="455 OCEAN PARKWAY, BROOKLYN, NY, 11218", login_used=False,
        review_screenshot_path="/tmp/review.png", confirmation_screenshot_path="/tmp/confirmation.png",
    )


def test_final_click_callback_persists_submitting_and_cannot_run_twice(client, monkeypatch):
    job_id = _seed_job()

    def submit(_payload, *, before_submit, **_kwargs):
        assert before_submit() is True
        with get_session() as session:
            assert session.get(FilingJob, job_id).state == "submitting"
        assert before_submit() is False
        return _receipt()

    monkeypatch.setattr(portal_worker, "submit_elevator_complaint", submit)
    result = portal_worker.run_portal_filing_once(verify_lookup=False)
    assert result["ok"] is True
    with get_session() as session:
        assert session.get(FilingJob, job_id).state == "submitted"


@pytest.mark.parametrize("error", [RuntimeError("connection lost after final click"), PortalSubmissionUncertain("receipt not confirmed")])
def test_post_click_failure_is_unknown_and_never_reclaimed(client, monkeypatch, error):
    job_id = _seed_job()

    def submit(_payload, *, before_submit, **_kwargs):
        assert before_submit()
        raise error

    monkeypatch.setattr(portal_worker, "submit_elevator_complaint", submit)
    result = portal_worker.run_portal_filing_once(verify_lookup=False)
    assert result["ok"] is False
    assert result["submission_unknown"] is True
    with get_session() as session:
        job = session.get(FilingJob, job_id)
        assert job.state == "submission_unknown"
        job.claimed_at = (datetime.now(timezone.utc) - timedelta(days=1)).isoformat()
        session.commit()
    with get_session() as session:
        assert claim_next_job(session)[0] is None
        assert session.get(FilingJob, job_id).state == "submission_unknown"


def test_pre_submit_failure_remains_retryable(client, monkeypatch):
    job_id = _seed_job()

    def submit(*_args, **_kwargs):
        raise RuntimeError("address widget unavailable before review")

    monkeypatch.setattr(portal_worker, "submit_elevator_complaint", submit)
    result = portal_worker.run_portal_filing_once(verify_lookup=False)
    assert result["submission_unknown"] is False
    with get_session() as session:
        assert session.get(FilingJob, job_id).state == "failed"
        assert claim_next_job(session)[0].job_id == job_id


def test_receipt_is_committed_before_optional_lookup(client, monkeypatch):
    job_id = _seed_job()

    def submit(_payload, *, before_submit, **_kwargs):
        assert before_submit()
        return _receipt()

    def lookup(*_args, **_kwargs):
        with get_session() as session:
            assert session.get(FilingJob, job_id).state == "submitted"
            assert session.query(ServiceRequestCase).one().service_request_number == "311-77778888"
        raise RuntimeError("status lookup unavailable")

    monkeypatch.setattr(portal_worker, "submit_elevator_complaint", submit)
    monkeypatch.setattr(portal_worker, "lookup_service_request_status", lookup)
    result = portal_worker.run_portal_filing_once()
    assert result["ok"] is True
    assert result["lookup_verified"] is False
    with get_session() as session:
        assert session.get(FilingJob, job_id).state == "submitted"
        assert claim_next_job(session)[0] is None


def test_receipt_persistence_failure_keeps_unknown_and_receipt_for_reconciliation(client, monkeypatch):
    job_id = _seed_job()

    def submit(_payload, *, before_submit, **_kwargs):
        assert before_submit()
        return _receipt()

    def fail_persistence(*_args, **_kwargs):
        raise RuntimeError("receipt transaction failed")

    monkeypatch.setattr(portal_worker, "submit_elevator_complaint", submit)
    monkeypatch.setattr(portal_worker, "create_case_from_filing_job", fail_persistence)
    result = portal_worker.run_portal_filing_once(verify_lookup=False)
    assert result["ok"] is False
    assert result["service_request_number"] == "311-77778888"
    with get_session() as session:
        job = session.get(FilingJob, job_id)
        assert job.state == "submission_unknown"
        assert "portal_receipt=311-77778888" in job.notes
        assert session.query(ServiceRequestCase).count() == 0
        assert claim_next_job(session)[0] is None


@pytest.mark.parametrize("state", ["submitting", "submission_unknown"])
def test_uncertain_jobs_block_equivalent_aliases_and_survive_incident_closure(client, state):
    job_id = _seed_job()
    with get_session() as session:
        job = session.get(FilingJob, job_id)
        job.state = state
        job.claimed_at = (datetime.now(timezone.utc) - timedelta(days=1)).isoformat()
        incident = session.get(Incident, job.incident_id)
        alias = Incident(
            incident_id="lifecycle-alias", category=incident.category, asset=incident.asset,
            severity=incident.severity, status="open", start_ts=incident.start_ts,
            start_ts_epoch=incident.start_ts_epoch, last_ts_epoch=incident.last_ts_epoch,
            title=incident.title, summary=incident.summary, proof_refs="",
            report_count=1, witness_count=1, confidence=80, needs_review=False,
        )
        session.add(alias)
        session.flush()
        alias_job = ensure_filing_job_for_incident(session, alias)
        assert alias_job.state == "skipped"
        # Even a legacy/manually queued duplicate must be blocked at claim time.
        alias_job.state = "pending"
        incident.status = "closed"
        session.commit()
    with get_session() as session:
        assert claim_next_job(session)[0] is None
        assert session.get(FilingJob, job_id).state == state
        assert session.query(FilingJob).filter_by(incident_id="lifecycle-alias").one().state == "skipped"


def test_new_report_at_review_refreshes_same_job_instead_of_permanently_skipping(client, monkeypatch):
    job_id = _seed_job()

    def submit(_payload, *, before_submit, **_kwargs):
        with get_session() as session:
            incident = session.get(Incident, "lifecycle-elevator")
            incident.report_count += 1
            session.commit()
        assert before_submit() is False
        raise PortalSubmissionCancelled("payload changed before final submit")

    monkeypatch.setattr(portal_worker, "submit_elevator_complaint", submit)
    result = portal_worker.run_portal_filing_once(verify_lookup=False)
    assert result["requeued"] is True
    assert result["skipped"] is False
    with get_session() as session:
        job = session.get(FilingJob, job_id)
        assert job.state == "pending"
        incident = session.get(Incident, job.incident_id)
        assert job.payload_json == build_filing_draft(incident).payload_json()
        assert claim_next_job(session)[0].job_id == job_id
        assert session.query(FilingJob).count() == 1


def test_repeated_review_cancellations_respect_attempt_limit(client, monkeypatch):
    job_id = _seed_job()
    monkeypatch.setenv("AUTO_FILE_MAX_PORTAL_ATTEMPTS", "1")

    def submit(_payload, *, before_submit, **_kwargs):
        with get_session() as session:
            incident = session.get(Incident, "lifecycle-elevator")
            incident.report_count += 1
            session.commit()
        assert before_submit() is False
        raise PortalSubmissionCancelled("payload changed before final submit")

    monkeypatch.setattr(portal_worker, "submit_elevator_complaint", submit)
    result = portal_worker.run_portal_filing_once(verify_lookup=False)
    assert result["ok"] is False
    assert result["state"] == "failed"
    with get_session() as session:
        assert claim_next_job(session)[0] is None
        assert session.get(FilingJob, job_id).state == "failed"


def test_new_manual_receipt_blocks_an_already_queued_job_at_claim(client):
    job_id = _seed_job()
    with get_session() as session:
        session.add(ServiceRequestCase(service_request_number="311-12345678", incident_id="lifecycle-elevator", source="whatsapp_message"))
        session.commit()
    with get_session() as session:
        job, skipped = claim_next_job(session)
        assert job is None
        assert skipped == 1
        queued = session.get(FilingJob, job_id)
        assert queued.state == "skipped"
        assert queued.attempts == 0
        assert "already has service request 311-12345678" in queued.notes


def test_manual_receipt_arriving_during_portal_review_cancels_without_refiling(client, monkeypatch):
    job_id = _seed_job()

    def submit(_payload, *, before_submit, **_kwargs):
        with get_session() as session:
            session.add(ServiceRequestCase(service_request_number="311-12345678", incident_id="lifecycle-elevator", source="whatsapp_message"))
            session.commit()
        assert before_submit() is False
        raise PortalSubmissionCancelled("tenant supplied an existing service request")

    monkeypatch.setattr(portal_worker, "submit_elevator_complaint", submit)
    result = portal_worker.run_portal_filing_once(verify_lookup=False)
    assert result["skipped"] is True
    assert result["requeued"] is False
    with get_session() as session:
        assert session.get(FilingJob, job_id).state == "skipped"
        assert session.query(ServiceRequestCase).one().service_request_number == "311-12345678"
        assert claim_next_job(session)[0] is None


def test_known_entry_migration_blocks_before_submit_and_stops_repeat_attempts(client, monkeypatch):
    from packages.nyc311 import form_contract
    job_id = _seed_job()
    calls = []
    def drift(*args, **kwargs):
        calls.append(1)
        raise form_contract.PortalContractBlocked('review_and_receipt_unverified')
    monkeypatch.setattr(portal_worker, "submit_elevator_complaint", drift)
    first = portal_worker.run_portal_filing_once(verify_lookup=False)
    assert first['state'] == 'blocked_portal' and not first['ok']
    assert not form_contract._path().exists()  # A per-job hold does not disable the form globally.
    second = portal_worker.run_portal_filing_once(verify_lookup=False)
    assert second['ok'] and second['job'] is None
    assert len(calls) == 1
    with get_session() as session:
        job = session.get(FilingJob, job_id)
        assert job.attempts == 1 and job.last_error.startswith(form_contract.ADAPTER_REVISION)
        assert not job.claimed_at and not job.completed_at
        assert session.query(ServiceRequestCase).count() == 0


@pytest.mark.parametrize("state,attempts", [("failed",3),("submission_unknown",1),("submitting",1),("claimed",1),("skipped",0),("submitted",1)])
def test_offline_form_preview_cannot_replay_historical_or_uncertain_job(client, state, attempts):
    from packages.nyc311.planner import assisted_preview_payload
    job_id = _seed_job()
    with get_session() as session:
        job = session.get(FilingJob, job_id)
        job.state = state; job.attempts = attempts
        session.commit()
        with pytest.raises(ValueError):
            assisted_preview_payload(session, job_id)
        session.expire_all()
        assert session.get(FilingJob, job_id).state == state


def test_filing_outcomes_expose_missing_and_exhausted_jobs_even_with_session_and_old_cases_ready(client, monkeypatch):
    from packages.nyc311 import filing_health, form_contract
    job_id = _seed_job()
    with get_session() as session:
        job = session.get(FilingJob, job_id)
        job.state = 'failed'; job.attempts = 3; job.last_error = 'fixture private contact and location'
        session.commit()
        filing_health.snapshot(session)
    form_contract.save({'state':'blocked','reason':'review_and_receipt_unverified','form':form_contract.NEW_FORM})
    payload = client.get('/health').json()['nyc311_filing']
    assert payload['has_error'] and payload['state']=='filing_needs_attention'
    assert payload['failed'] == payload['exhausted'] == 1
    assert payload['awaiting_reconciliation'] == 0 and payload['last_receipt_at'] is None
    assert payload['adapter']['reason'] == 'review_and_receipt_unverified'
    assert 'private contact' not in str(payload)


@pytest.mark.parametrize('missing_fence', [True, False])
def test_unfenced_receipt_or_cross_job_receipt_is_quarantined(client, monkeypatch, missing_fence):
    job_id = _seed_job()
    if not missing_fence:
        with get_session() as session:
            session.add(ServiceRequestCase(service_request_number='311-77778888', source='manual_chat'))
            session.commit()
    def submit(_payload, *, before_submit, **kwargs):
        if not missing_fence:
            assert before_submit() is True
        return _receipt()
    monkeypatch.setattr(portal_worker, "submit_elevator_complaint", submit)
    assert portal_worker.run_portal_filing_once(verify_lookup=False)['state'] == 'submission_unknown'
    with get_session() as session:
        assert session.get(FilingJob, job_id).state == 'submission_unknown'
        assert session.query(ServiceRequestCase).count() == (0 if missing_fence else 1)
        assert session.query(ServiceRequestCase).filter_by(filing_job_id=job_id).count() == 0
