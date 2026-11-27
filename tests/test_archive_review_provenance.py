import json
from datetime import datetime, timezone

import pytest

from packages.db import RawMessage, MessageDecision, get_session
from packages.incident import source_observation as facts
from scripts import audit_whatsapp_export_decisions as audit
from scripts import run_weekly_chat_export_audit as weekly


def stored_source(session, message_id, words, provenance):
    raw = RawMessage(message_id=message_id, text=words, sender_hash="fixture", source="zip_import",
                     chat_name="Fixture Tenants", ts_epoch=1800000000)
    obs = facts.deterministic_live_observation(words)
    if provenance == "provider":
        obs["review_id"] = "resp_" + "9a" * 25
    old_model = json.dumps({"review_status":"error","review_error":"insufficient_quota"})
    final = {"observation":obs}
    if provenance == "source_audit":
        final.update(historical_audit=True, review_method="retained_source_and_chronology_audit",
                     review_status="completed", reviewed_at=datetime.now(timezone.utc).isoformat())
    if provenance == "approved_audit":
        final.update(review_status="completed", review_basis="approved_full_source_audit")
    d=MessageDecision(message_id=message_id,chosen_source="source_observation" if provenance=="approved_audit" else "audited_source_observation",
                      final_json=json.dumps(final),llm_json=old_model,is_issue=True)
    session.add(raw);session.flush();session.add(d);session.flush()
    return raw,d


@pytest.mark.parametrize(("lineage","expected"), [("provider","completed"),("source_audit","source_adjudicated"),
                                                 ("approved_audit","source_adjudicated"),("unproven","failed")])
def test_archive_uses_source_bound_receipt_and_keeps_historical_provider_error(client, lineage, expected):
    with get_session() as s:
        raw,d=stored_source(s,"fixture","North lift out.",lineage)
        original=(d.final_json,d.llm_json)
        assert audit.llm_review_details(d,text=raw.text,raw=raw)[0]==expected
        assert (d.final_json,d.llm_json)==original
        raw.text="South lift out."
        assert audit.llm_review_details(d,text=raw.text,raw=raw)[0]=="failed"
        assert audit.protected_source_review(d)


def test_weekly_retries_neither_accepted_adjudications_nor_protected_broken_rows(client,tmp_path,monkeypatch):
    monkeypatch.setenv("LLM_MODE", "off")
    monkeypatch.setattr("packages.incident.extractor.LLM_MODE", "off")
    archive=tmp_path/"WhatsApp Chat - Fixture Tenants.txt"
    archive.write_text("[11/27/26, 9:00:00 AM] Fixture: North lift out.\n[11/27/26, 9:01:00 AM] Fixture: South lift out.\n")
    msgs=list(weekly.iter_export_messages(archive))
    with get_session() as s:
        for msg,state in zip(msgs,("source_audit","unproven")):
            raw,d=stored_source(s,msg.message_id,msg.text,state)
            raw.source="zip_import";raw.ts_epoch=msg.ts_epoch
        s.commit()
    monkeypatch.setattr("packages.incident.extractor.classify_and_upsert_incident",lambda *a,**kw:pytest.fail("protected data sent for reclassification"))
    result=weekly.retry_incomplete_llm_reviews(archive,since="2026-11-27",llm_mode="all")
    assert result["pending_before"]==1 and result["protected_review_required"]==1 and result["attempted"]==0
    summary=audit.run_audit(export_path=archive,since="2026-11-27",out_dir=tmp_path/"audit",require_llm_review=True)
    assert summary["source_reviews_adjudicated"]==1
    assert summary["llm_review_completed"]==0 and summary["llm_review_required"]==1
    assert summary["llm_review_failed"]==1 and not summary["ok"]


def test_receiver_verifies_partition_and_real_sheet_stage_for_provenance_aware_receipt():
    from scripts import sync_cloud_chat_export_inbox as receiver
    from scripts import run_cloud_recovery_cycle as cloud

    summary = dict(ok=True,parsed_messages=5,audited_messages=5,matched_messages=5,unique_physical_message_ids=5,
        missing_db_messages=0,missing_decisions=0,llm_review_complete=True,llm_review_failed=0,llm_review_missing=0,
        llm_review_required=2,llm_review_completed=2,source_reviews_adjudicated=2,llm_review_not_applicable=1,
        sheet_sync_requested=True,sheet_sync_complete=True,sheet_readback_requested=True,sheet_readback_verified=True,
        sheet_readback_audit={"ok":True})
    now=datetime.now(timezone.utc)
    stages={k:{"state":"complete"} for k in ("upload","discovery","download","processing","audit","sheet_sync","sheet_readback","acknowledgement")}
    receipt=dict(receipt_version=1, acknowledged_at=now.isoformat(), uploaded_at=now.isoformat(),
                 sha256="0"*64, stages=stages,audit=receiver._require_certifiable_audit(summary))
    assert cloud._verified_filing_receipt(receipt,now=now)
    assert receipt["audit"]["source_reviews_adjudicated"]==2 and receipt["audit"]["llm_review_not_applicable"]==1
    with pytest.raises(receiver.LegacyReceiptCertificationError):
        receiver._require_certifiable_audit({**summary,"sheet_readback_verified":False})
    for tamper in ({"source_reviews_adjudicated":1},{"llm_review_required":3},{"llm_review_not_applicable":True}):
        with pytest.raises(receiver.LegacyReceiptCertificationError):
            receiver._require_certifiable_audit({**summary,**tamper})
        assert not cloud._verified_filing_receipt({**receipt,"audit":{**receipt["audit"],**tamper}},now=now)
