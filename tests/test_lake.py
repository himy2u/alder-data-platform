from datetime import UTC, datetime

from edp.chain import build_chain, split_notices
from edp.lake import (
    jsonl_to_parquet,
    read_parquet_rows,
    read_silver_iceberg,
    write_silver_iceberg,
)

MOCK = "tests/fixtures/two_notices.jsonl"


def test_bronze_parquet_round_trip(tmp_path):
    bronze = tmp_path / "bronze.parquet"

    jsonl_to_parquet(MOCK, bronze)
    rows = read_parquet_rows(bronze)

    assert len(rows) == 2
    assert rows[0]["source_notice_id"] == "NTC-0001"
    assert rows[0]["action"] == "NEW"


def test_silver_iceberg_round_trip(tmp_path):
    warehouse = tmp_path / "warehouse"
    bronze = tmp_path / "bronze.parquet"
    jsonl_to_parquet(MOCK, bronze)

    good, _dead = split_notices(read_parquet_rows(bronze))
    write_silver_iceberg(build_chain(good), warehouse)

    rows = read_silver_iceberg(warehouse)

    assert [r["event_version"] for r in rows] == [1, 2]
    assert [r["change_type"] for r in rows] == ["NEW", "CORRECTION"]
    assert rows[0]["recorded_to"] == datetime(2026, 12, 11, 14, 0, tzinfo=UTC)
    assert rows[1]["recorded_to"] == datetime(9999, 12, 31, 0, 0, tzinfo=UTC)
