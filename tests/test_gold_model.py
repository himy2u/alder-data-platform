import json
from datetime import UTC, datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from edp.asof import status_for
from edp.gold_model import STATUS_ROWS, publish_star, read_star
from edp.lake import read_silver_iceberg
from edp.pipeline import run_lake
from edp.serve import snapshots, status_counts, status_history, watchlist


def utc(month, day, hour=12):
    return datetime(2026, month, day, hour, 0, tzinfo=UTC)


def read_jsonl(path):
    return [json.loads(line) for line in Path(path).read_text().splitlines()]


def build_star(tmp_path, days=((12, 5), (12, 10), (12, 15))):
    pq.write_table(pa.Table.from_pylist(read_jsonl("tests/fixtures/brief_notices.jsonl")), tmp_path / "b.parquet")
    run_lake(tmp_path / "b.parquet", tmp_path / "wh", tmp_path / "dead.jsonl")
    silver = read_silver_iceberg(tmp_path / "wh")
    seed = read_jsonl("tests/fixtures/dim_facility_seed.jsonl")
    for month, day in days:
        publish_star(silver, seed, utc(month, day), tmp_path / "wh")
    return tmp_path / "wh"


def test_status_dimension_agrees_with_the_status_rule():
    for count in range(8):
        events = [{"event_id": f"E{i}"} for i in range(count)]
        matches = [r["status"] for r in STATUS_ROWS
                   if r["min_events"] <= count and (r["max_events"] is None or count <= r["max_events"])]
        assert matches == [status_for(events)], count


def test_every_fact_row_joins_to_every_dimension(tmp_path):
    star = read_star(build_star(tmp_path))
    facilities = {f["facility_id"] for f in star["facility"]}
    statuses = {s["status"] for s in star["status"]}
    types = {t["stress_event_type_id"] for t in star["event_type"]}
    assert {f["facility_id"] for f in star["fact"]} <= facilities
    assert {f["status"] for f in star["fact"]} <= statuses
    assert {b["stress_event_type_id"] for b in star["bridge"]} <= types
    assert {b["facility_id"] for b in star["bridge"]} <= facilities


def test_bridge_row_count_equals_the_fact_event_count(tmp_path):
    star = read_star(build_star(tmp_path))
    for f in star["fact"]:
        in_bridge = [b for b in star["bridge"] if b["snapshot_k"] == f["snapshot_k"] and b["facility_id"] == f["facility_id"]]
        assert len(in_bridge) == f["active_event_count"]


def test_rerun_of_the_same_snapshot_does_not_duplicate_anything(tmp_path):
    warehouse = build_star(tmp_path, days=((12, 15), (12, 15), (12, 15)))
    star = read_star(warehouse)
    assert len(star["fact"]) == 3
    assert len(star["bridge"]) == 2
    assert len(star["facility"]) == 3
    assert len(star["status"]) == 3


def test_status_by_day_matches_the_hand_worked_brief(tmp_path):
    history = status_history(build_star(tmp_path))
    assert [history["FAC-101"]["by_snapshot"][utc(12, d)] for d in (5, 10, 15)] == ["Watchlist"] * 3
    assert [history["FAC-102"]["by_snapshot"][utc(12, d)] for d in (5, 10, 15)] == ["Normal", "Watchlist", "Normal"]
    assert [history["FAC-103"]["by_snapshot"][utc(12, d)] for d in (5, 10, 15)] == ["Normal"] * 3


def test_watchlist_on_dec_10_names_both_facilities_and_their_events(tmp_path):
    rows = watchlist(build_star(tmp_path), utc(12, 10))
    assert [(r["facility_id"], r["business_line"], [e["event_name"] for e in r["events"]]) for r in rows] == [
        ("FAC-101", "PRIVATE_DEBT", ["Covenant waiver"]),
        ("FAC-102", "PRIVATE_EQUITY", ["Covenant waiver"]),
    ]


def test_watchlist_defaults_to_the_latest_snapshot_and_filters_by_business_line(tmp_path):
    warehouse = build_star(tmp_path)
    assert snapshots(warehouse)[-1] == utc(12, 15)
    latest = watchlist(warehouse)
    assert [(r["facility_id"], [e["event_id"] for e in r["events"]]) for r in latest] == [("FAC-101", ["EVT-1", "EVT-3"])]
    assert watchlist(warehouse, utc(12, 10), business_line="PRIVATE_EQUITY")[0]["facility_id"] == "FAC-102"
    assert watchlist(warehouse, utc(12, 15), business_line="PRIVATE_EQUITY") == []


def test_status_counts_by_business_line(tmp_path):
    counts = status_counts(build_star(tmp_path), utc(12, 10))
    assert counts == {
        ("PRIVATE_DEBT", "Watchlist"): 1,
        ("PRIVATE_DEBT", "Normal"): 1,
        ("PRIVATE_EQUITY", "Watchlist"): 1,
    }


def test_facility_status_includes_normal_facilities_worst_first(tmp_path):
    from edp.serve import facility_status
    rows = facility_status(build_star(tmp_path), utc(12, 10))
    assert [(r["facility_id"], r["status_label"]) for r in rows] == [
        ("FAC-101", "Watchlist"), ("FAC-102", "Watchlist"), ("FAC-103", "Normal")]
