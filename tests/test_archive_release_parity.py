import json
from datetime import datetime, timezone

import pytest

from packages.db import FilingJob, MessageDecision, RawMessage, get_session
from packages.incident import extractor
from packages.sheets import verified_additions as additive
from packages.sheets.schema import PUBLIC_LOG_HEADERS, PUBLIC_LOG_SECTION
from scripts import audit_whatsapp_export_decisions as audit
from scripts import run_weekly_chat_export_audit as weekly
from scripts import sync_cloud_chat_export_inbox as inbox


@pytest.fixture(autouse=True)
def restore_model_configuration(monkeypatch):
    monkeypatch.setenv("LLM_MODE", extractor.LLM_MODE)
    monkeypatch.setattr(extractor, "LLM_MODE", extractor.LLM_MODE)


def test_distinct_archive_witness_is_retained_through_import_audit_and_reconciliation(client, tmp_path):
    from packages.incident.cross_source_reconciliation import find_exact_cross_source_duplicate_pairs
    from packages.tasker_capture import find_recent_cross_source_duplicate, witnessed_archive
    p = tmp_path / "WhatsApp Chat - Fixture Tenants.txt"
    words = "Both elevators are down."
    p.write_text(f"[11/27/26, 9:00:00 AM] Witness A: {words}\n[11/27/26, 9:00:07 AM] Witness B: {words}\n")
    first, second = audit.iter_export_messages(p)
    with get_session() as s:
        s.add(RawMessage(message_id="web-a", chat_name=first.chat_name, sender=first.sender,
                         sender_hash="fixture-a", source="whatsapp_web", text=words, ts_epoch=first.ts_epoch))
        s.commit()
        assert audit._match_export_message(s, first)[0].message_id == "web-a"
        assert audit._match_export_message(s, second)[0] is None

    for expected in (1, 0):
        response = client.post("/ingest/export", headers={"Authorization": "Bearer test-token"},
                               files={"file": (p.name, p.read_bytes(), "text/plain")})
        assert response.status_code == 200
        assert response.json()["inserted"] == expected
    with get_session() as s:
        a,b=[audit._match_export_message(s, x)[0] for x in (first,second)]
        assert a.message_id != b.message_id and (a.sender,b.sender)==(first.sender,second.sender)
        assert witnessed_archive(b)
        p.write_text(f"[11/27/26, 9:00:07 AM] Witness B: {words}\n")
        singleton, = audit.iter_export_messages(p)
        assert audit._match_export_message(s, singleton)[0].message_id == b.message_id
        assert find_recent_cross_source_duplicate(s,text=words,ts_epoch=first.ts_epoch,
            sources=("zip_import", "export"),sender=first.sender) is None
        assert find_exact_cross_source_duplicate_pairs(s) == []
        assert s.query(FilingJob).count() == 0


def test_exact_live_observation_gets_real_model_route_only_on_archive_retry(client, tmp_path, monkeypatch):
    from packages.llm import classifier
    from packages.incident import source_observation as observations
    p = tmp_path / "WhatsApp Chat - Fixture Tenants.txt"
    p.write_text("[11/27/26, 9:00:00 AM] Witness A: North lift out.\n")
    m, = audit.iter_export_messages(p)
    monkeypatch.setenv("SOURCE_OBSERVATIONS_REQUIRED", "1")
    monkeypatch.setattr(extractor, "LLM_MODE", "all")
    monkeypatch.setattr(classifier, "llm_enabled", lambda: True)
    calls=[]
    def provider(prompt, **kwargs):
        calls.append(prompt)
        obs=observations.deterministic_live_observation(m.text)
        return dict(is_issue=True,signal_type="report",category="elevator",asset="elevator_north",
                    event_type="outage",severity=3,confidence=99,title="North lift out",summary="North lift out.",
                    refers_to_open_incident=False,close_incident=False,needs_review=False,
                    observation={k:obs[k] for k in observations.SCHEMA["required"]})
    monkeypatch.setattr(classifier, "call_openai_json", provider)
    with get_session() as s:
        raw=RawMessage(message_id="live-source",chat_name=m.chat_name,sender=m.sender,sender_hash="fixture",
                       source="whatsapp_web",text=m.text,ts_epoch=m.ts_epoch,ts_iso=m.ts_iso)
        s.add(raw);s.flush()
        extractor.classify_and_upsert_incident(s,raw,allow_filing_job=False);s.commit()
        assert calls == []
    first=weekly.retry_incomplete_llm_reviews(p,since="2026-11-27",llm_mode="all")
    again=weekly.retry_incomplete_llm_reviews(p,since="2026-11-27",llm_mode="all")
    assert first["completed"]==1 and first["failed"]==0 and again["attempted"]==0 and len(calls)==1
    with get_session() as s:
        assert s.query(FilingJob).count()==0


@pytest.mark.parametrize(("failure","calls_expected"),[("invalid_model_output",2),("insufficient_quota",1)])
def test_retry_preserves_independent_success_and_stops_on_shared_failure(client,tmp_path,monkeypatch,failure,calls_expected):
    p=tmp_path/"WhatsApp Chat - Fixture Tenants.txt"
    p.write_text("[11/27/26, 9:00:00 AM] A: First pending report\n[11/27/26, 9:02:00 AM] B: Second report\n")
    rows=audit.iter_export_messages(p)
    with get_session() as s:
        for m in rows:
            s.add(RawMessage(message_id=m.message_id,sender=m.sender,chat_name=m.chat_name,text=m.text,
                             sender_hash="fixture",source="zip_import",ts_epoch=m.ts_epoch))
            s.flush();s.add(MessageDecision(message_id=m.message_id,llm_json="{}"))
        s.commit()
    calls=[]
    def classify(s,raw,*,allow_filing_job,require_model_review):
        assert require_model_review and not allow_filing_job
        calls.append(raw.message_id)
        decision=s.get(MessageDecision,raw.message_id)
        decision.llm_json=json.dumps({"review_status":"error","review_error":failure} if raw.message_id==rows[0].message_id
                                    else {"review_status":"completed"})
    monkeypatch.setattr(extractor,"classify_and_upsert_incident",classify)
    result=weekly.retry_incomplete_llm_reviews(p,since="2026-11-27",llm_mode="all")
    assert calls == [m.message_id for m in rows][:calls_expected]
    assert (result["failed"],result["completed"])==(1,calls_expected-1)


def test_remote_refresh_retains_only_same_digest_matching_review_subtotals():
    now=datetime.now(timezone.utc).isoformat();key="pending/example"
    stages={k:{"state":"complete"} for k in inbox.RECEIPT_STAGE_NAMES}
    shared=dict(audited_messages=1189,llm_review_required=1115,llm_review_completed=1115,
                llm_review_failed=0,llm_review_missing=0)
    remote=dict(key=key,sha256="a"*64,receipt_version=1,stages=stages,acknowledged_at=now,audit=shared)
    def merged(existing):
        state={"receipts":{key:existing}}
        inbox._merge_completed_receipts(state,[remote])
        return state["receipts"][key]
    local={**remote,"audit":{**shared,"source_reviews_adjudicated":12,"llm_review_not_applicable":62}}
    assert merged(local)["audit"]==local["audit"]
    conflicting = {**local, "status":"ready", "audit":{**local["audit"],"llm_review_required":1114,
                    "llm_review_completed":1114,"source_reviews_adjudicated":13}}
    assert merged(conflicting)["status"]=="audit_error"
    assert merged({**local,"sha256":"b"*64})["audit"]==shared
    assert merged({**local,"audit":{**local["audit"],"source_reviews_adjudicated":13}})["audit"]==shared


def test_partial_projection_preserves_prior_rows_and_only_adds_verified_sources():
    header=tuple(PUBLIC_LOG_HEADERS)
    old=("2026-11-25","Prior","Elevator","","=HYPERLINK(kept)")
    goods=("2026-11-26","Verified","Elevator")
    bad=("2026-11-27","Awaiting review","Unverified")
    grid=[("Category","Updates","311 filings","Latest update","Latest issue"),(PUBLIC_LOG_SECTION,),header,old,(),("311 case watch",),("Case","NYC status"),("official","Open")]
    lineage=[dict(message_id="good",row=goods,observation_ready=True),dict(message_id="bad",row=bad,observation_ready=False)]
    selected,added=additive.eligible_rows(grid,[bad,goods,old],lineage,{"good","bad"})
    assert (selected,added)==([goods,old],1)
    with pytest.raises(ValueError,match="previous public report"):
        additive.eligible_rows(grid,[goods,old[:-1]],lineage,{"good"})
    with pytest.raises(ValueError,match="Case watch changed"):
        additive.verify_layout_before_write(grid,grid[:-1])

def test_partial_publication_rechecks_the_reviewed_revision(client):
    raw = RawMessage(message_id="sample", chat_name="Fixture", sender_hash="resident", source="zip_import",
                     ts_epoch=1790000000, text="North lift out.")
    decision = MessageDecision(message_id="sample", chosen_source="source_observation", final_json="original", llm_json="accepted")
    receipts = {"sample": additive.review_fingerprint(raw, decision)}
    sources, decisions = {"sample": raw}, {"sample": decision}
    assert additive.matching_review_ids(receipts, sources, decisions) == {"sample"}
    raw.text = "South lift out."
    assert additive.matching_review_ids(receipts, sources, decisions) == set()
    raw.text = "North lift out."
    decision.final_json = "changed"
    assert additive.matching_review_ids(receipts, sources, decisions) == set()
