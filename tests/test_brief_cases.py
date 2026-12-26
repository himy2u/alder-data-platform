import json
from datetime import UTC, datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from edp.asof import active_events, status_for
from edp.lake import read_silver_iceberg
from edp.pipeline import run_lake

FIXTURE = "tests/fixtures/brief_notices.jsonl"


def dt(text):
    month_day, hhmm = text.split(" ")
    month, day = month_day.split("-")
    hour, minute = hhmm.split(":")
    return datetime(2026, int(month), int(day), int(hour), int(minute), tzinfo=UTC)


# (case, K, V, facility, expected (event_id, event_version) pairs, expected status)
CASES = [
    ("Q1", "12-05 12:00", "12-03 12:00", "FAC-101", [], "NORMAL"),
    ("Q2", "12-05 12:00", "12-05 12:00", "FAC-101", [("EVT-2", 1)], "WATCHLIST"),
    ("Q3", "12-10 12:00", "12-03 12:00", "FAC-101", [("EVT-1", 1)], "WATCHLIST"),
    ("Q4", "12-15 12:00", "12-08 12:00", "FAC-101", [("EVT-1", 2), ("EVT-2", 1), ("EVT-3", 1)], "WATCHLIST_HIGH_RISK"),
    ("Q5a", "12-10 12:00", "12-02 12:00", "FAC-101", [("EVT-1", 1)], "WATCHLIST"),
    ("Q5b", "12-12 12:00", "12-02 12:00", "FAC-101", [], "NORMAL"),
    ("Q6", "12-08 12:00", "12-12 12:00", "FAC-101", [], "NORMAL"),
    ("Q7", "12-15 12:00", "12-12 12:00", "FAC-101", [("EVT-1", 2), ("EVT-3", 1)], "WATCHLIST"),
    ("Q8a", "12-10 12:00", "12-08 12:00", "FAC-102", [("EVT-4", 1)], "WATCHLIST"),
    ("Q8b", "12-15 12:00", "12-08 12:00", "FAC-102", [], "NORMAL"),
    # boundaries (added by us, not in the brief): K exactly on a recorded_from / recorded_to edge
    ("B1_k_equals_recorded_from", "12-09 10:00", "12-02 12:00", "FAC-101", [("EVT-1", 1)], "WATCHLIST"),
    ("B2_k_equals_recorded_to", "12-11 14:00", "12-02 12:00", "FAC-101", [], "NORMAL"),
]


@pytest.fixture(scope="module")
def silver_rows(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("brief")
    notices = [json.loads(line) for line in Path(FIXTURE).read_text().splitlines()]
    pq.write_table(pa.Table.from_pylist(notices), tmp / "bronze.parquet")
    run_lake(tmp / "bronze.parquet", tmp / "wh", tmp / "dead.jsonl")
    return read_silver_iceberg(tmp / "wh")


@pytest.mark.parametrize("case,k,v,facility,expected,status", CASES, ids=[c[0] for c in CASES])
def test_brief_case(silver_rows, case, k, v, facility, expected, status):
    events = active_events(silver_rows, facility, dt(k), dt(v))

    assert sorted((e["event_id"], e["event_version"]) for e in events) == expected
    assert status_for(events) == status
