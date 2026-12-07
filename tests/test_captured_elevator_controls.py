import json
from pathlib import Path

from playwright.sync_api import sync_playwright

from packages.incident import source_observation as observations
from packages.whatsapp.web_capture import _extract_visible_rows
from scripts import sync_chat_export_inbox as inbox


def test_rendered_whatsapp_text_carries_inline_count_into_the_observation():
    with sync_playwright() as pw:
        browser = pw.chromium.launch()
        try:
            page = browser.new_page()
            page.set_content("""<main id="main"><div data-pre-plain-text="[12/4/26, 6:12 PM] Tenant: ">
              <div aria-label="Quoted"><span class="selectable-text">Old report</span></div>
              <span class="selectable-text">Not sure if being worked on but currently back to <img alt="1️⃣"> elevator/lift<img alt="attachment.jpg"></span>
              </div></main>""")
            row, = _extract_visible_rows(page)
            assert row["text"] == "Not sure if being worked on but currently back to 1️⃣ elevator/lift"
            assert "image" not in row["media_kinds"]
            report = observations.deterministic_live_observation(row["text"])
            assert report["state"] == "partial_service" and report["asset"] is None
            assert observations.filing_condition(report)
            assert report["source_quote"] == row["text"] and report["review_status"] == "completed"
        finally:
            browser.close()


def test_lobby_failure_and_alternate_floor_are_not_reversed_or_given_an_invented_time():
    text = "I press 2nd flr when L doesn't move the car."
    wrong = observations.deterministic_live_observation("North lift out.")
    wrong["public_summary"] = "Pressing the second floor does not move the elevator."
    corrected = observations.bind(wrong, text)
    assert corrected["review_status"] == "completed" and corrected["time_scope"] == "uncertain"
    assert corrected["asset"] is None and "when the lobby button does not move" in corrected["public_summary"]
    assert not observations.filing_condition(corrected)
    limited = observations.deterministic_live_observation("North lift has been a no go to basement for many, many weeks.")
    assert limited["state"] == "malfunction" and limited["asset"] == "elevator_north"
    assert observations.filing_condition(limited)
    assert "basement" in limited["public_summary"] and limited["review_status"] == "completed"
    for other in ["Are we back to one elevator?", "Back to one elevator tomorrow.", "I press 2nd flr when L works."]:
        assert observations.deterministic_live_observation(other) is None


def test_evicted_known_export_does_not_hide_a_different_pending_file(tmp_path, monkeypatch):
    import zipfile, shutil
    source=tmp_path/"iCloud"; source.mkdir();dest=tmp_path/"staged";dest.mkdir()
    saved=source/"chat.zip"
    with zipfile.ZipFile(saved,"w") as archive:archive.writestr("_chat.txt","source")
    copy=dest/saved.name;shutil.copy2(saved,copy)
    status=tmp_path/"state.json"
    status.write_text(json.dumps(dict(last_processed_fingerprint=inbox.file_fingerprint(saved),last_staged_export=str(copy),last_result={"audit_summary":{"ok":True}})))
    monkeypatch.setattr(inbox,"newest_export",lambda dirs: None)
    pending=[saved]
    monkeypatch.setattr(inbox,"newest_pending_export",lambda *a,**k:pending[0])
    def check():
        return inbox.sync_once(source_dirs=[source],dest_dir=dest,state_path=status,since="2026-12-01")["action"]
    assert check()=="unchanged_skip"
    pending[0]=source/"new.zip"; pending[0].touch()
    assert check()=="waiting_for_download"
    pending[0]=saved;copy.unlink()
    assert check()=="waiting_for_download"
