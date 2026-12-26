import json
from datetime import UTC, datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from edp.asof import daily_scan
from edp.lake import read_gold_snapshots, read_silver_iceberg, write_gold_snapshot
from edp.pipeline import run_lake


def utc(month, day, hour, minute):
    return datetime(2026, month, day, hour, minute, tzinfo=UTC)


def build_silver(tmp_path):
    notices = [json.loads(line) for line in Path("tests/fixtures/brief_notices.jsonl").read_text().splitlines()]
    pq.write_table(pa.Table.from_pylist(notices), tmp_path / "b.parquet")
    run_lake(tmp_path / "b.parquet", tmp_path / "wh", tmp_path / "dead.jsonl")
    return read_silver_iceberg(tmp_path / "wh")


def _owned(rows):
    return [dict(r, tenant_id="TEN-001", data_owner_id="GP-001") for r in rows]


def test_daily_scan_includes_facilities_with_no_events(tmp_path):
    silver = build_silver(tmp_path)

    scan = daily_scan(silver, ["FAC-101", "FAC-102", "FAC-103"], utc(12, 15, 12, 0))

    assert [(r["facility_id"], r["status"], r["event_ids"]) for r in scan] == [
        ("FAC-101", "WATCHLIST", "EVT-1,EVT-3"),
        ("FAC-102", "NORMAL", ""),
        ("FAC-103", "NORMAL", ""),
    ]


def test_each_snapshot_stores_the_k_it_used_and_a_rerun_does_not_duplicate(tmp_path):
    silver = build_silver(tmp_path)
    facilities = ["FAC-101", "FAC-102"]
    k1, k2 = utc(12, 10, 12, 0), utc(12, 15, 12, 0)

    write_gold_snapshot(_owned(daily_scan(silver, facilities, k1)), tmp_path / "wh")
    write_gold_snapshot(_owned(daily_scan(silver, facilities, k2)), tmp_path / "wh")
    write_gold_snapshot(_owned(daily_scan(silver, facilities, k2)), tmp_path / "wh")

    rows = read_gold_snapshots(tmp_path / "wh")
    assert len(rows) == 4
    by_k = {(r["snapshot_k"], r["facility_id"]): r["status"] for r in rows}
    assert by_k[(k1, "FAC-101")] == "WATCHLIST"
    assert by_k[(k2, "FAC-102")] == "NORMAL"
