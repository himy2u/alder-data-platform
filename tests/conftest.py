import json
from datetime import UTC, datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from edp.gold_model import publish_star
from edp.lake import read_silver_iceberg
from edp.pipeline import run_lake


@pytest.fixture
def star_warehouse(tmp_path):
    """Lake built from the brief's notices with the Gold star published for Dec 05, 10 and 15."""
    notices = [json.loads(line) for line in Path("tests/fixtures/brief_notices.jsonl").read_text().splitlines()]
    pq.write_table(pa.Table.from_pylist(notices), tmp_path / "b.parquet")
    run_lake(tmp_path / "b.parquet", tmp_path / "wh", tmp_path / "dead.jsonl")
    silver = read_silver_iceberg(tmp_path / "wh")
    seed = [json.loads(line) for line in Path("tests/fixtures/dim_facility_seed.jsonl").read_text().splitlines()]
    for day in (5, 10, 15):
        publish_star(silver, seed, datetime(2026, 12, day, 12, 0, tzinfo=UTC), tmp_path / "wh")
    return tmp_path / "wh"
