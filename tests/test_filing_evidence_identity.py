from copy import deepcopy
from datetime import datetime, timezone
import json

import pytest

from packages.db import FilingJob, Incident, MessageDecision, RawMessage, ServiceRequestCase, get_session
from packages.nyc311.drafts import build_filing_draft
from packages.nyc311.filing_identity import filing_identity
from packages.nyc311.planner import claim_next_job, ensure_filing_job_for_incident
from packages.nyc311.portal_worker import _begin_submission


@pytest.fixture
def incident(client, monkeypatch):
    monkeypatch.setenv("BUILDING_STREET_ADDRESS", "100 Sample Parkway")
    monkeypatch.setenv("BUILDING_FULL_ADDRESS", "100 Sample Parkway, Brooklyn, NY, 11218")
    stamp = datetime.now(timezone.utc).replace(microsecond=0)
    with get_session() as session:
        for key in ("original-event", "regrouped-history"):
            session.add(Incident(incident_id=key, category="elevator", asset="elevator_north",
                status="open", title="North elevator outage", summary="North elevator down.",
                start_ts=stamp.isoformat(), start_ts_epoch=int(stamp.timestamp()), last_ts_epoch=int(stamp.timestamp()),
                proof_refs="witness-a,witness-b,witness-c", report_count=3, witness_count=2,
                needs_review=False, severity=4, confidence=95))
        session.add(RawMessage(message_id="witness-a", sender_hash="fixture", text="North elevator is out.",
                               source="whatsapp_web", ts_epoch=int(stamp.timestamp()), ts_iso=stamp.isoformat()))
        session.flush()
        session.add(MessageDecision(message_id="witness-a", incident_id="original-event", is_issue=True,
                                    category="elevator", event_type="outage", confidence=95))
        session.commit()
    return "original-event"


def prior_job(session, incident_id, state):
    draft = build_filing_draft(session.get(Incident, incident_id))
    previous = deepcopy(draft.payload)
    previous["description"] = "Prior summary of the North car with one witness and one report."
    previous["incident"].update(proof_refs="witness-a", report_count=1, witness_count=1)
    previous["building"].pop("full_address")
    previous["building"]["street_address"] = "100 SAMPLE PKWY"
    # The immutable payload still names the same original incident, but a
    # historical regrouping redirected the relational link and queue key.
    job = FilingJob(dedupe_key="311:regrouped-history", incident_id="regrouped-history", state=state,
                    complaint_type=draft.complaint_type, form_target=draft.form_target,
                    payload_json=json.dumps(previous), attempts=1)
    session.add(job)
    session.flush()
    if state == "submitted":
        session.add(ServiceRequestCase(service_request_number="311-90000001", filing_job_id=job.job_id,
                                       incident_id="regrouped-history", status="submitted"))
        session.flush()
    return job


@pytest.mark.parametrize("state", ["submitted", "submission_unknown", "submitting"])
def test_legacy_regrouped_reworded_event_cannot_queue_or_claim_again(incident, state):
    with get_session() as session:
        old = prior_job(session, incident, state)
        duplicate = ensure_filing_job_for_incident(session, session.get(Incident, incident))
        assert duplicate.state == "skipped" and str(old.job_id) in duplicate.notes
        duplicate.state = "pending"  # Simulate an already-queued job at deployment.
        session.commit()
        assert claim_next_job(session)[0] is None
        assert duplicate.state == "skipped" and duplicate.attempts == 0
        assert old.state == state and old.attempts == 1


def test_matching_confirmation_arrives_while_the_form_is_open(incident):
    with get_session() as session:
        job = ensure_filing_job_for_incident(session, session.get(Incident, incident))
        session.commit()
        assert claim_next_job(session)[0] is job
        session.commit()
        job_id = job.job_id
    # The city confirmation arrives after claim; there is no directly linked
    # case on the new incident, so evidence must also be checked at final arm.
    with get_session() as session:
        prior_job(session, incident, "submitted")
        session.commit()
    assert not _begin_submission(job_id)
    with get_session() as session:
        assert session.get(FilingJob, job_id).state == "skipped"
        assert session.query(ServiceRequestCase).count() == 1


def test_source_identity_precedes_prose_and_incident_group(incident):
    with get_session() as session:
        draft = build_filing_draft(session.get(Incident, incident))
    original = draft.payload
    original["source_evidence"] = {"message_id":"source-a", "source_sha256":"old-hash"}
    def identity(payload):
        return filing_identity(draft.complaint_type,draft.form_target,json.dumps(payload))
    revised = deepcopy(original)
    revised.update(description="A qualified rewrite of the report", incident_id="new-group")
    revised["source_evidence"]["source_sha256"] = "edited-hash"
    assert identity(original).matches(identity(revised))
    revised["source_evidence"]["message_id"] = "source-b"
    assert not identity(original).matches(identity(revised))
    revised["description"] = original["description"]
    assert identity(original).matches(identity(revised))  # Another witness can corroborate this same event.


@pytest.mark.parametrize("changed", ["observed", "asset", "address", "incident", "proof"])
def test_shared_legacy_proof_cannot_merge_other_episodes(incident, changed):
    with get_session() as session:
        draft = build_filing_draft(session.get(Incident, incident))
    original = draft.payload
    revised = deepcopy(original)
    revised["description"] = "Different source wording."
    if changed == "observed":
        original["incident"]["start_ts"] = "2026-03-15T12:01:00Z"
        revised["incident"]["start_ts"] = "2026-03-15T12:02:00Z"
    elif changed == "asset":
        revised["incident"]["asset"] = "elevator_south"
    elif changed == "address":
        revised["building"]["street_address"] = "102 Sample Parkway"
    elif changed == "incident":
        revised["incident_id"] = "other-episode"
    else:
        revised["incident"]["proof_refs"] = "witness-d,witness-e"
    def identity(payload):
        return filing_identity(draft.complaint_type,draft.form_target,json.dumps(payload))
    assert not identity(original).matches(identity(revised))


def test_legacy_alias_time_rounded_to_the_minute(incident):
    with get_session() as session:
        draft = build_filing_draft(session.get(Incident, incident))
    old = deepcopy(draft.payload)
    old["incident"].update(start_ts="2026-03-25T01:41:59Z", proof_refs="export")
    current = deepcopy(draft.payload)
    current["incident"].update(start_ts="2026-03-25T01:41:00Z", proof_refs="live")
    current["incident_id"] = "fresh-group"
    def identity(payload):
        return filing_identity(draft.complaint_type, draft.form_target, json.dumps(payload))
    assert identity(old).matches(identity(current))
    current["incident"]["start_ts"] = "2026-03-25T01:57:00Z"
    assert not identity(old).matches(identity(current))


def test_only_legacy_source_matches_modern_primary_even_after_a_regroup(incident):
    with get_session() as session:
        draft = build_filing_draft(session.get(Incident, incident))
    old = deepcopy(draft.payload)
    old["description"] = "A summary that has since been rewritten."
    old["incident"]["proof_refs"] = "witness-a"
    modern = deepcopy(draft.payload)
    modern.update(incident_id="rekeyed", source_evidence={"message_id":"witness-a"})
    def identity(payload):
        return filing_identity(draft.complaint_type, draft.form_target, json.dumps(payload))
    assert identity(old).matches(identity(modern)) and identity(modern).matches(identity(old))
    old["incident"]["proof_refs"] = "witness-a,context-a"
    assert not identity(old).matches(identity(modern))
