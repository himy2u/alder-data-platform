import json
import shutil
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from edp.lake import read_silver_iceberg
from edp.pipeline import run_lake


def test_dropping_silver_and_rebuilding_from_bronze_gives_the_same_rows(tmp_path):
    notices = [json.loads(line) for line in Path("tests/fixtures/brief_notices.jsonl").read_text().splitlines()]
    pq.write_table(pa.Table.from_pylist(notices), tmp_path / "b.parquet")

    run_lake(tmp_path / "b.parquet", tmp_path / "wh", tmp_path / "dead.jsonl")
    before = read_silver_iceberg(tmp_path / "wh")

    shutil.rmtree(tmp_path / "wh")
    run_lake(tmp_path / "b.parquet", tmp_path / "wh", tmp_path / "dead.jsonl")
    after = read_silver_iceberg(tmp_path / "wh")

    assert len(before) == 6
    assert before == after
