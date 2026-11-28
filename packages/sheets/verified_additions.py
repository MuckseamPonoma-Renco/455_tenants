"""Constrain an incomplete archive to adding individually verified public reports."""
from collections import Counter
from contextlib import contextmanager
import hashlib
import json

from sqlalchemy import text

from packages.db import engine
from packages.sheets.schema import PUBLIC_LOG_HEADERS, PUBLIC_LOG_SECTION


@contextmanager
def public_writer():
    # This lock covers live public writers. Deployment tooling separately holds
    # (455311, 3) across source changes and then calls the ordinary writer.
    if engine.dialect.name != "postgresql":
        yield
        return
    with engine.begin() as connection:
        if not connection.scalar(text("SELECT pg_try_advisory_xact_lock(455311, 4)")):
            raise RuntimeError("Another Tenant Log writer is active")
        yield


def review_fingerprint(raw, decision):
    """Bind the private archive review to the exact stored source and its decision."""
    fields = (raw.message_id, raw.chat_name, raw.sender_hash, raw.ts_iso, raw.ts_epoch,
              raw.text, raw.attachments, decision.chosen_source, decision.final_json, decision.llm_json)
    return hashlib.sha256(json.dumps(fields, ensure_ascii=False, separators=(",", ":")).encode()).hexdigest()


def matching_review_ids(receipts, raw_by_id, decisions):
    return {mid for mid, fingerprint in receipts.items() if mid in raw_by_id and mid in decisions
            and review_fingerprint(raw_by_id[mid], decisions[mid]) == fingerprint}


def cells(row):
    values = ["" if value is None else str(value) for value in row]
    while values and not values[-1]:
        values.pop()
    return tuple(values)


def read_grid(service, workbook, tab):
    name = "'" + tab.replace("'", "''") + "'"
    response = service.spreadsheets().get(
        spreadsheetId=workbook, ranges=[f"{name}!A:ZZ"],
        fields="sheets(properties(title,hidden),data(rowData(values(formattedValue,userEnteredValue))))",
    ).execute()
    sheets = response["sheets"]
    if len(sheets) != 1 or sheets[0]["properties"].get("title") != tab or sheets[0]["properties"].get("hidden"):
        raise ValueError("Public Tenant Log tab could not be verified")
    rows = []
    for row in sheets[0]["data"][0].get("rowData", []):
        rows.append(cells([(cell.get("userEnteredValue") or {}).get("formulaValue", cell.get("formattedValue", ""))
                           for cell in row.get("values", [])]))
    while rows and not rows[-1]:
        rows.pop()
    return rows


def sections(grid):
    start = grid.index((PUBLIC_LOG_SECTION,))
    if grid[start + 1] != tuple(PUBLIC_LOG_HEADERS):
        raise ValueError("Public report header has changed")
    end = grid.index(("311 case watch",), start + 2)
    reports = [r for r in grid[start + 2:end] if r]
    if len(reports) == 1 and reports[0][1:3] == ("Quiet", "No public incidents yet"):
        reports = []
    return grid[:start], reports, grid[end:]


def eligible_rows(live_grid, rendered_reports, lineage, message_ids):
    previous = sections(live_grid)[1]
    previous_rows = set(previous)
    eligible = Counter(cells(item["row"]) for item in lineage
                       if item["observation_ready"] and item["message_id"] in message_ids)
    retained = []
    seen = 0
    for report in rendered_reports:
        row = cells(report)
        if seen < len(previous) and row == previous[seen]:
            seen += 1
        elif eligible[row] > 0 and row not in previous_rows:
            eligible[row] -= 1
        else:
            continue
        retained.append(report)
    if seen != len(previous):
        raise ValueError("A previous public report changed; partial publication held")
    return retained, len(retained) - len(previous)


def verify_layout_before_write(live_grid, new_grid):
    old_summary, _, old_cases = sections(live_grid)
    new_summary, _, new_cases = sections(new_grid)
    if old_cases != new_cases:
        raise ValueError("Case watch changed; partial publication held")
    # The only legitimate prefix differences are renderer-owned dashboard
    # metrics (value/description) and the category table under its exact header.
    old_header = ("Category", "Updates", "311 filings", "Latest update", "Latest issue")
    def template(summary):
        header = summary.index(old_header)
        prefix = []
        for row in summary[:header]:
            if row and row[0] in {"Last refresh", "Published updates", "Most common issue type", "Latest update"}:
                row = (row[0], *row[2:])
            if row and row[0] == "Messages awaiting review":
                row = (row[0],)
            prefix.append(row)
        return prefix
    if template(old_summary) != template(new_summary) or any(
        v.startswith("=") for row in old_summary for v in row
    ):
        raise ValueError("Dashboard structure changed; partial publication held")
