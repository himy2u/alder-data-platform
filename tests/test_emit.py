"""The emitted notices are valid, repeatable, and load through the same rules as the brief's notices."""

import importlib.util
import json
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from edp.chain import split_notices
from edp.lake import read_silver_iceberg
from edp.pipeline import run_lake

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"


def _load(name):
    spec = importlib.util.spec_from_file_location(name, SCRIPTS / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


emit = _load("emit_notices")


def test_same_seed_gives_same_notices():
    assert emit.make_notices(30, seed=3) == emit.make_notices(30, seed=3)


def test_different_seed_gives_different_notices():
    assert emit.make_notices(30, seed=3) != emit.make_notices(30, seed=4)


def test_notices_are_in_arrival_order_with_unique_ids():
    notices = emit.make_notices(60, seed=7)
    arrivals = [n["recorded_from"] for n in notices]
    assert arrivals == sorted(arrivals)
    ids = [n["source_notice_id"] for n in notices]
    assert len(ids) == len(set(ids))


def test_feed_contains_late_corrections_and_retractions():
    actions = {n["action"] for n in emit.make_notices(200, seed=7)}
    assert {"NEW", "CORRECT", "VOID"} <= actions


def test_no_notice_is_rejected_by_the_intake_rules():
    good, dead = split_notices(emit.make_notices(200, seed=7))
    assert dead == []
    assert good


@pytest.mark.parametrize("seed", [1, 7, 21])
def test_emitted_notices_publish_to_silver(tmp_path, seed):
    notices = emit.make_notices(80, seed=seed)
    pq.write_table(pa.Table.from_pylist(notices), tmp_path / "bronze.parquet")
    result = run_lake(tmp_path / "bronze.parquet", tmp_path / "warehouse", tmp_path / "dead.jsonl")
    assert result["status"] == "published"
    assert result["dead_letters"] == 0
    silver = read_silver_iceberg(tmp_path / "warehouse")
    assert len(silver) == len(notices)


def test_hash_ignores_nothing_that_changes_meaning():
    a, b = emit.make_notices(40, seed=7)[:2]
    assert a["record_hash"] != b["record_hash"]
    json.dumps(a)


def test_emitted_notices_conform_to_the_data_contract():
    from edp.contract import check_notice

    for notice in emit.make_notices(200, seed=7):
        assert check_notice(notice) == [], notice["source_notice_id"]
