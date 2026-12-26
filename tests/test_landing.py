from edp.lake import jsonl_to_parquet, read_silver_iceberg
from edp.pipeline import run_lake


def test_landing_file_to_bronze_parquet_to_silver(tmp_path):
    jsonl_to_parquet("tests/fixtures/brief_notices.jsonl", tmp_path / "bronze.parquet")

    result = run_lake(tmp_path / "bronze.parquet", tmp_path / "wh", tmp_path / "dead.jsonl")

    assert result["status"] == "published"
    assert len(read_silver_iceberg(tmp_path / "wh")) == 6
