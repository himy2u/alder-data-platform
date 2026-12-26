import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from edp.chain import check_chains
from edp.pipeline import run_lake


def n(nid, event="EVT-1", rf="2026-12-09T10:00:00Z", action="NEW", seq=1, batch="B-0001"):
    return {
        "source_notice_id": nid, "event_id": event, "facility_id": "FAC-101",
        "stress_event_type_id": "COVENANT_WAIVER",
        "valid_from": "2026-12-01T00:00:00Z", "valid_to": "2026-12-31T00:00:00Z",
        "recorded_from": rf, "source_seq_no": seq, "action": action, "tenant_id": "TEN-001",
        "data_owner_id": "GP-001", "source_system": "SRC-A", "batch_id": batch,
        "inserted_at": rf, "record_hash": nid,
    }


def bronze(tmp_path, notices):
    pq.write_table(pa.Table.from_pylist(notices), tmp_path / "b.parquet")
    return tmp_path / "b.parquet", tmp_path / "wh", tmp_path / "dead.jsonl"


def nothing_published(tmp_path):
    return not (tmp_path / "wh").exists() and not (tmp_path / "dead.jsonl").exists()


def test_a_failed_chain_check_quarantines_the_batch(tmp_path, monkeypatch):
    b, wh, dead = bronze(tmp_path, [n("NTC-1")])

    def broken_chain(notices):
        return [dict(x, event_version=1, change_type="NEW", recorded_to="9999-12-31T00:00:00Z") for x in notices] * 2

    monkeypatch.setattr("edp.pipeline.build_chain", broken_chain)
    result = run_lake(b, wh, dead)

    assert result["status"] == "quarantined"
    assert result["reason"] == "chain_check_failed"
    saved = json.loads((tmp_path / "quarantine" / "full_run.json").read_text())
    assert saved["reason"] == "chain_check_failed"
    assert nothing_published(tmp_path)


def test_more_than_half_bad_notices_quarantines_the_batch(tmp_path):
    b, wh, dead = bronze(tmp_path, [n("NTC-1"), n("NTC-2", action="ZZZ"), n("NTC-3", action="YYY")])

    result = run_lake(b, wh, dead)

    assert result["status"] == "quarantined"
    assert result["reason"] == "too_many_dead_letters"
    saved = json.loads((tmp_path / "quarantine" / "full_run.json").read_text())
    assert saved["dead_letters"] == 2 and saved["notices_in_scope"] == 3
    assert nothing_published(tmp_path)


def test_one_bad_notice_in_three_is_published_with_a_dead_letter(tmp_path):
    b, wh, dead = bronze(tmp_path, [n("NTC-1"), n("NTC-2", event="EVT-2"), n("NTC-3", action="ZZZ")])

    result = run_lake(b, wh, dead)

    assert result["status"] == "published"
    assert result["silver_rows"] == 2 and result["dead_letters"] == 1
    assert len(dead.read_text().splitlines()) == 1
    assert not (tmp_path / "quarantine").exists()


def test_a_lost_row_quarantines_with_reconciliation_failed(tmp_path, monkeypatch):
    from edp import pipeline

    b, wh, dead = bronze(tmp_path, [n("NTC-1"), n("NTC-2", rf="2026-12-11T14:00:00Z", action="CORRECT", seq=2)])
    real = pipeline.build_chain
    monkeypatch.setattr("edp.pipeline.build_chain", lambda chain: real(chain)[:-1])

    result = run_lake(b, wh, dead)

    assert result["status"] == "quarantined"
    assert result["reason"] == "reconciliation_failed"
    assert nothing_published(tmp_path)


def test_the_quarantine_file_is_named_after_the_batch(tmp_path):
    b, wh, dead = bronze(tmp_path, [n("NTC-1", batch="B-0007", action="ZZZ")])

    run_lake(b, wh, dead, batch_ids={"B-0007"})

    assert Path(tmp_path / "quarantine" / "B-0007.json").exists()


def test_check_blocks_a_repeated_notice_id():
    rows = [
        dict(n("NTC-1"), event_version=1, recorded_to="2026-12-11T14:00:00Z"),
        dict(n("NTC-1", rf="2026-12-11T14:00:00Z"), event_version=2, recorded_to="9999-12-31T00:00:00Z"),
    ]
    with pytest.raises(ValueError, match="duplicate"):
        check_chains(rows)
