import json
import warnings
from datetime import datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.expressions import AlwaysTrue, And, EqualTo, In
from pyiceberg.transforms import DayTransform, IdentityTransform

# The first load deletes nothing, so the table library warns. Expected, not a problem.
warnings.filterwarnings("ignore", message="Delete operation did not match any records")

SILVER_TABLE = "silver.soft_stress_events_bitemporal"
TIME_COLUMNS = ["valid_from", "valid_to", "recorded_from", "recorded_to", "inserted_at"]


def jsonl_to_parquet(jsonl_path, parquet_path):
    rows = []
    with open(jsonl_path) as f:
        for line in f:
            rows.append(json.loads(line))
    pq.write_table(pa.Table.from_pylist(rows), parquet_path)


def read_parquet_rows(parquet_path):
    return pq.read_table(parquet_path).to_pylist()


def _catalog(warehouse):
    warehouse = Path(warehouse)
    warehouse.mkdir(parents=True, exist_ok=True)
    return SqlCatalog(
        "local",
        uri=f"sqlite:///{warehouse}/catalog.db",
        warehouse=f"file://{warehouse}",
    )


SORT_COLUMNS = ["data_owner_id", "facility_id", "recorded_to", "valid_to"]


def _silver_table(catalog, arrow_table):
    """Create Silver partitioned by tenant_id with the sort order (facility_id, recorded_to, valid_to)."""
    catalog.create_namespace_if_not_exists("silver")
    try:
        return catalog.load_table(SILVER_TABLE)
    except NoSuchTableError:
        table = catalog.create_table(SILVER_TABLE, schema=arrow_table.schema)
        with table.update_spec() as spec:
            spec.add_identity("tenant_id")
        with table.update_sort_order() as order:
            for column in SORT_COLUMNS:
                order.asc(column, IdentityTransform())
        return table


def _gold_table(catalog, name, arrow_table):
    """Create a Gold table partitioned by the day of snapshot_k when it has that column."""
    catalog.create_namespace_if_not_exists(name.split(".")[0])
    try:
        return catalog.load_table(name)
    except NoSuchTableError:
        table = catalog.create_table(name, schema=arrow_table.schema)
        if "snapshot_k" in arrow_table.schema.names:
            with table.update_spec() as spec:
                spec.add_field("snapshot_k", DayTransform(), "snapshot_day")
        return table


def _sorted(arrow_table):
    return arrow_table.sort_by([(c, "ascending") for c in ["tenant_id"] + SORT_COLUMNS])


def _to_arrow(rows):
    typed = []
    for row in rows:
        row = dict(row)
        for col in TIME_COLUMNS:
            if isinstance(row.get(col), str):
                row[col] = datetime.fromisoformat(row[col])
        typed.append(row)
    return pa.Table.from_pylist(typed)


def replace_events_in_silver(rows, warehouse):
    """Delete every row of the touched events, then add the rebuilt rows, in one commit."""
    arrow_table = _to_arrow(rows)
    catalog = _catalog(warehouse)
    table = _silver_table(catalog, arrow_table)

    touched = {}
    for row in rows:
        touched.setdefault(row["tenant_id"], set()).add(row["event_id"])

    with table.transaction() as tx:
        for tenant, event_ids in touched.items():
            tx.delete(And(EqualTo("tenant_id", tenant), In("event_id", sorted(event_ids))))
        tx.append(_sorted(arrow_table))


def write_silver_iceberg(rows, warehouse):
    arrow_table = _to_arrow(rows)
    catalog = _catalog(warehouse)
    table = _silver_table(catalog, arrow_table)
    table.append(_sorted(arrow_table))


def read_silver_iceberg(warehouse):
    table = _catalog(warehouse).load_table(SILVER_TABLE)
    rows = table.scan().to_arrow().to_pylist()
    return sorted(rows, key=lambda r: r["event_version"])


GOLD_TABLE = "gold.fct_facility_status_daily"


def write_gold_snapshot(scan_rows, warehouse):
    """Append a scan to the Gold snapshot table. Rerunning the same snapshot_k replaces it."""
    arrow_table = _to_arrow(scan_rows)
    catalog = _catalog(warehouse)
    table = _gold_table(catalog, GOLD_TABLE, arrow_table)
    with table.transaction() as tx:
        for k, tenant in {(r["snapshot_k"], r["tenant_id"]) for r in scan_rows}:
            tx.delete(And(EqualTo("snapshot_k", k.isoformat()), EqualTo("tenant_id", tenant)))
        tx.append(arrow_table)


def read_gold_snapshots(warehouse):
    table = _catalog(warehouse).load_table(GOLD_TABLE)
    rows = table.scan().to_arrow().to_pylist()
    return sorted(rows, key=lambda r: (r["snapshot_k"], r["facility_id"]))


def _equals(columns, values):
    conditions = [EqualTo(c, v.isoformat() if hasattr(v, "isoformat") else v) for c, v in zip(columns, values, strict=True)]
    return conditions[0] if len(conditions) == 1 else And(*conditions)


def replace_rows(table_name, rows, warehouse, key=None):
    """Replace rows of a Gold table in one commit.

    key=None replaces the whole table (small shared dimension tables).
    key="snapshot_k", or a list such as ["snapshot_k", "tenant_id"], replaces only the rows whose key
    values are present in rows (rerun safe, and one tenant never replaces another tenant's rows).
    """
    if not rows:
        return
    arrow_table = _to_arrow(rows)
    catalog = _catalog(warehouse)
    existed = catalog.table_exists(table_name)
    table = _gold_table(catalog, table_name, arrow_table)
    with table.transaction() as tx:
        if existed and key is None:
            tx.delete(AlwaysTrue())
        elif existed:
            columns = [key] if isinstance(key, str) else list(key)
            for values in {tuple(r[c] for c in columns) for r in rows}:
                tx.delete(_equals(columns, values))
        tx.append(arrow_table)


def read_table_rows(table_name, warehouse):
    return _catalog(warehouse).load_table(table_name).scan().to_arrow().to_pylist()
