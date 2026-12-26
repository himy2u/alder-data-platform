import json

import pyarrow as pa
import pyarrow.parquet as pq

from edp import pipeline
from edp.chain import split_notices
from edp.lake import read_silver_iceberg
from edp.pipeline import run_lake


def notice(nid, event_id="EVT-1", rf="2026-12-09T10:00:00Z", action="NEW", seq=1,
           vf="2026-12-01T00:00:00Z", vt="2026-12-31T00:00:00Z", batch="B-0001", rhash="h1"):
    return {
        "source_notice_id": nid, "event_id": event_id, "facility_id": "FAC-101",
        "stress_event_type_id": "COVENANT_WAIVER", "valid_from": vf, "valid_to": vt,
        "recorded_from": rf, "source_seq_no": seq, "action": action, "tenant_id": "TEN-001",
        "data_owner_id": "GP-001", "source_system": "SRC-A", "batch_id": batch,
        "inserted_at": rf, "record_hash": rhash,
    }


def reasons(dead):
    return [(d["source_notice_id"], d["reason"]) for d in dead]


def test_missing_event_id_goes_to_dead_letter():
    good, dead = split_notices([notice("NTC-1", event_id=None), notice("NTC-2", event_id="")])
    assert good == []
    assert reasons(dead) == [("NTC-1", "missing_event_id"), ("NTC-2", "missing_event_id")]


def test_valid_from_after_valid_to_goes_to_dead_letter():
    good, dead = split_notices([notice("NTC-1", vf="2026-12-31T00:00:00Z", vt="2026-12-01T00:00:00Z")])
    assert good == []
    assert reasons(dead) == [("NTC-1", "invalid_valid_range")]


def test_a_resent_identical_notice_is_dropped_once():
    good, dead = split_notices([notice("NTC-1"), notice("NTC-1")])
    assert len(good) == 1
    assert dead == []


def test_a_resent_notice_with_changed_content_goes_to_dead_letter():
    good, dead = split_notices([notice("NTC-1", rhash="h1"), notice("NTC-1", rhash="h2")])
    assert len(good) == 1
    assert reasons(dead) == [("NTC-1", "notice_changed_on_resend")]


def test_void_with_no_earlier_version_goes_to_dead_letter(tmp_path):
    void = notice("NTC-9", event_id="EVT-9", action="VOID", vf=None, vt=None)
    pq.write_table(pa.Table.from_pylist([notice("NTC-1"), void]), tmp_path / "b.parquet")

    run_lake(tmp_path / "b.parquet", tmp_path / "wh", tmp_path / "dead.jsonl")

    assert [r["event_id"] for r in read_silver_iceberg(tmp_path / "wh")] == ["EVT-1"]
    dead = [json.loads(x) for x in (tmp_path / "dead.jsonl").read_text().splitlines()]
    assert reasons(dead) == [("NTC-9", "void_without_earlier_version")]


def test_rerunning_does_not_duplicate_dead_letters(tmp_path):
    bad = notice("NTC-9", action="ZZZ")
    pq.write_table(pa.Table.from_pylist([notice("NTC-1"), bad]), tmp_path / "b.parquet")

    run_lake(tmp_path / "b.parquet", tmp_path / "wh", tmp_path / "dead.jsonl")
    run_lake(tmp_path / "b.parquet", tmp_path / "wh", tmp_path / "dead.jsonl")

    assert len((tmp_path / "dead.jsonl").read_text().splitlines()) == 1


def test_a_batch_rebuilds_only_the_events_it_touched(tmp_path, monkeypatch):
    first = [notice("NTC-1", event_id="EVT-1"), notice("NTC-3", event_id="EVT-2", rf="2026-12-04T09:00:00Z")]
    pq.write_table(pa.Table.from_pylist(first), tmp_path / "b1.parquet")
    run_lake(tmp_path / "b1.parquet", tmp_path / "wh", tmp_path / "dead.jsonl")

    second = first + [notice("NTC-2", event_id="EVT-1", rf="2026-12-11T14:00:00Z", action="CORRECT", seq=2, batch="B-0002")]
    pq.write_table(pa.Table.from_pylist(second), tmp_path / "b2.parquet")

    rebuilt = []
    real = pipeline.build_chain

    def spy(chain):
        rebuilt.append(chain[0]["event_id"])
        return real(chain)

    monkeypatch.setattr("edp.pipeline.build_chain", spy)
    run_lake(tmp_path / "b2.parquet", tmp_path / "wh", tmp_path / "dead.jsonl", batch_ids={"B-0002"})

    assert rebuilt == ["EVT-1"]
    rows = read_silver_iceberg(tmp_path / "wh")
    assert sorted((r["event_id"], r["event_version"]) for r in rows) == [("EVT-1", 1), ("EVT-1", 2), ("EVT-2", 1)]
