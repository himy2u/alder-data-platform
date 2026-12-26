import json

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from edp.chain import check_chains
from edp.lake import read_silver_iceberg
from edp.pipeline import run_lake

OPEN_END = "9999-12-31T00:00:00Z"


def notice(notice_id, event_id, recorded_from, action="NEW", seq=1, tenant="TEN-001"):
    return {
        "source_notice_id": notice_id,
        "event_id": event_id,
        "facility_id": "FAC-101",
        "stress_event_type_id": "COVENANT_WAIVER",
        "valid_from": "2026-12-01T00:00:00Z",
        "valid_to": "2026-12-31T00:00:00Z",
        "recorded_from": recorded_from,
        "source_seq_no": seq,
        "action": action,
        "tenant_id": tenant,
        "data_owner_id": "GP-001",
        "source_system": "SRC-A",
        "batch_id": "B-0001",
        "inserted_at": recorded_from,
        "record_hash": "x",
    }


def write_bronze(path, notices):
    pq.write_table(pa.Table.from_pylist(notices), path)


N1 = notice("NTC-0001", "EVT-1", "2026-12-09T10:00:00Z")
N2 = notice("NTC-0002", "EVT-1", "2026-12-11T14:00:00Z", action="CORRECT", seq=2)
N3 = notice("NTC-0003", "EVT-2", "2026-12-04T09:00:00Z")


def test_two_events_get_separate_chains(tmp_path):
    write_bronze(tmp_path / "b.parquet", [N2, N1, N3])
    run_lake(tmp_path / "b.parquet", tmp_path / "wh", tmp_path / "dead.jsonl")

    rows = read_silver_iceberg(tmp_path / "wh")
    by_event = {}
    for r in rows:
        by_event.setdefault(r["event_id"], []).append(r)

    assert len(by_event["EVT-1"]) == 2
    assert len(by_event["EVT-2"]) == 1
    assert by_event["EVT-2"][0]["event_version"] == 1


def test_running_twice_gives_the_same_table(tmp_path):
    write_bronze(tmp_path / "b.parquet", [N1, N2])
    run_lake(tmp_path / "b.parquet", tmp_path / "wh", tmp_path / "dead.jsonl")
    run_lake(tmp_path / "b.parquet", tmp_path / "wh", tmp_path / "dead.jsonl")

    assert len(read_silver_iceberg(tmp_path / "wh")) == 2


def test_late_correction_closes_the_old_version(tmp_path):
    write_bronze(tmp_path / "b1.parquet", [N1])
    run_lake(tmp_path / "b1.parquet", tmp_path / "wh", tmp_path / "dead.jsonl")
    before = read_silver_iceberg(tmp_path / "wh")
    assert len(before) == 1
    assert before[0]["recorded_to"].year == 9999

    write_bronze(tmp_path / "b2.parquet", [N1, N2])
    run_lake(tmp_path / "b2.parquet", tmp_path / "wh", tmp_path / "dead.jsonl")
    after = read_silver_iceberg(tmp_path / "wh")

    assert len(after) == 2
    assert after[0]["recorded_to"].year == 2026
    assert after[1]["recorded_to"].year == 9999


def test_bad_notice_goes_to_dead_letter_and_the_rest_loads(tmp_path):
    bad = notice("NTC-0009", "EVT-3", "2026-12-05T00:00:00Z", action="ZZZ")
    write_bronze(tmp_path / "b.parquet", [N1, N2, bad])
    run_lake(tmp_path / "b.parquet", tmp_path / "wh", tmp_path / "dead.jsonl")

    assert len(read_silver_iceberg(tmp_path / "wh")) == 2
    dead = [json.loads(x) for x in (tmp_path / "dead.jsonl").read_text().splitlines()]
    assert [d["source_notice_id"] for d in dead] == ["NTC-0009"]


def test_check_blocks_two_open_rows():
    rows = [
        dict(N1, event_version=1, recorded_to=OPEN_END),
        dict(N2, event_version=2, recorded_to=OPEN_END),
    ]
    with pytest.raises(ValueError, match="open"):
        check_chains(rows)


def test_check_blocks_a_gap_in_the_chain():
    rows = [
        dict(N1, event_version=1, recorded_to="2026-12-10T00:00:00Z"),
        dict(N2, event_version=2, recorded_to=OPEN_END),
    ]
    with pytest.raises(ValueError, match="gap"):
        check_chains(rows)
