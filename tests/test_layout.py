"""Silver is partitioned by tenant_id and sorted by (data_owner_id, facility_id, recorded_to, valid_to).

These tests check the table layout and that readers can skip files. They do not time anything.
"""
from datetime import UTC, datetime

from pyiceberg.expressions import EqualTo, GreaterThan

from edp.chain import build_chain, split_notices
from edp.lake import (
    SILVER_TABLE,
    SORT_COLUMNS,
    _catalog,
    jsonl_to_parquet,
    read_parquet_rows,
    replace_events_in_silver,
)

MOCK = "tests/fixtures/two_notices.jsonl"


def _two_tenant_table(tmp_path):
    warehouse = tmp_path / "warehouse"
    bronze = tmp_path / "bronze.parquet"
    jsonl_to_parquet(MOCK, bronze)
    good, _dead = split_notices(read_parquet_rows(bronze))
    chain = build_chain(good)  # version 1 closed, version 2 open
    tenant_a = [dict(r, tenant_id="TENANT-A") for r in chain]
    tenant_b = [dict(r, tenant_id="TENANT-B", event_id="EVT-B") for r in chain[:1]]  # closed rows only
    replace_events_in_silver(tenant_a, warehouse)
    replace_events_in_silver(tenant_b, warehouse)
    return _catalog(warehouse).load_table(SILVER_TABLE)


def test_silver_is_partitioned_by_tenant_and_has_the_sort_order(tmp_path):
    table = _two_tenant_table(tmp_path)

    assert [f.name for f in table.spec().fields] == ["tenant_id"]
    schema = table.schema()
    ordered = [schema.find_column_name(f.source_id) for f in table.sort_order().fields]
    assert ordered == SORT_COLUMNS


def test_a_tenant_filter_reads_only_that_tenants_files(tmp_path):
    table = _two_tenant_table(tmp_path)

    all_files = list(table.scan().plan_files())
    tenant_files = list(table.scan(row_filter=EqualTo("tenant_id", "TENANT-A")).plan_files())

    assert len(all_files) == 2
    assert len(tenant_files) == 1


def test_the_open_row_scan_skips_a_file_with_only_closed_rows(tmp_path):
    table = _two_tenant_table(tmp_path)
    after_all_closures = datetime(2026, 12, 20, tzinfo=UTC)

    files = list(table.scan(row_filter=GreaterThan("recorded_to", after_all_closures)).plan_files())

    assert len(files) == 1  # the file holding only closed rows (tenant B) is skipped


def test_rows_are_stored_in_sort_order(tmp_path):
    table = _two_tenant_table(tmp_path)

    rows = table.scan(row_filter=EqualTo("tenant_id", "TENANT-A")).to_arrow().to_pylist()
    keys = [(r["data_owner_id"], r["facility_id"], r["recorded_to"], r["valid_to"]) for r in rows]

    assert keys == sorted(keys)


def test_gold_snapshot_tables_are_partitioned_by_snapshot_day(star_warehouse):
    from edp.gold_model import BRIDGE_TABLE, DIM_FACILITY
    from edp.lake import GOLD_TABLE

    catalog = _catalog(star_warehouse)

    for name in (GOLD_TABLE, BRIDGE_TABLE):
        table = catalog.load_table(name)
        assert [f.name for f in table.spec().fields] == ["snapshot_day"], name
        assert len(list(table.scan().plan_files())) == 3, name  # snapshots on Dec 05, 10 and 15
    assert catalog.load_table(DIM_FACILITY).spec().fields == ()


def test_one_snapshot_reads_only_its_own_files(star_warehouse):
    from edp.lake import GOLD_TABLE

    table = _catalog(star_warehouse).load_table(GOLD_TABLE)
    one_day = datetime(2026, 12, 10, 12, tzinfo=UTC)

    files = list(table.scan(row_filter=EqualTo("snapshot_k", one_day.isoformat())).plan_files())

    assert len(files) == 1
