import json
from pathlib import Path

from edp.chain import (
    build_chain,
    check_chains,
    group_by_event,
    split_notices,
    split_orphan_retractions,
    write_dead_letters,
)
from edp.lake import read_parquet_rows, replace_events_in_silver

# ASSUME: "most rows are bad" means more than half. Set from the source's real error rate later.
MAX_DEAD_RATIO = 0.5


def _quarantine(quarantine_dir, batch_ids, reason, detail, in_scope, dead):
    """Hold the whole batch back: save why, publish nothing."""
    folder = Path(quarantine_dir)
    folder.mkdir(parents=True, exist_ok=True)
    name = "_".join(sorted(batch_ids)) if batch_ids else "full_run"
    record = {
        "reason": reason,
        "detail": detail,
        "batch_ids": sorted(batch_ids) if batch_ids else None,
        "notices_in_scope": len(in_scope),
        "dead_letters": len(dead),
        "dead_notice_ids": [d.get("source_notice_id") for d in dead],
    }
    (folder / f"{name}.json").write_text(json.dumps(record, indent=2))
    return {"status": "quarantined", "reason": reason, "silver_rows": 0, "dead_letters": len(dead)}


def run_lake(bronze_path, warehouse, dead_path, batch_ids=None, quarantine_dir=None, max_dead_ratio=MAX_DEAD_RATIO):
    """Bronze Parquet in. Silver Iceberg and a dead letter file out, or the batch is quarantined.

    batch_ids=None rebuilds every event. With batch_ids, only events that have a notice in
    those batches are rebuilt, and each is rebuilt from ALL its notices in Bronze.
    Returns {"status": "published" | "quarantined", "reason", "silver_rows", "dead_letters"}.
    """
    if quarantine_dir is None:
        quarantine_dir = Path(dead_path).parent / "quarantine"

    notices = read_parquet_rows(bronze_path)
    in_scope = notices if batch_ids is None else [n for n in notices if n.get("batch_id") in batch_ids]

    good, dead = split_notices(notices)
    good, orphans = split_orphan_retractions(good)
    dead = dead + orphans

    groups = group_by_event(good)
    if batch_ids is not None:
        touched = {(n.get("tenant_id"), n.get("event_id")) for n in in_scope}
        groups = {key: chain for key, chain in groups.items() if key in touched}
        dead = [d for d in dead if d.get("batch_id") in batch_ids]

    if in_scope and len(dead) / len(in_scope) > max_dead_ratio:
        detail = f"{len(dead)} of {len(in_scope)} notices are bad"
        return _quarantine(quarantine_dir, batch_ids, "too_many_dead_letters", detail, in_scope, dead)

    expected_ids = {(n["tenant_id"], n["source_notice_id"]) for chain in groups.values() for n in chain}
    silver_rows = []
    for chain in groups.values():
        silver_rows.extend(build_chain(chain))

    missing = expected_ids - {(r["tenant_id"], r["source_notice_id"]) for r in silver_rows}
    if missing:
        detail = f"notices not in Silver: {sorted(missing)}"
        return _quarantine(quarantine_dir, batch_ids, "reconciliation_failed", detail, in_scope, dead)

    try:
        check_chains(silver_rows)
    except ValueError as error:
        return _quarantine(quarantine_dir, batch_ids, "chain_check_failed", str(error), in_scope, dead)

    write_dead_letters(dead, dead_path)
    if silver_rows:
        replace_events_in_silver(silver_rows, warehouse)
    return {"status": "published", "reason": None, "silver_rows": len(silver_rows), "dead_letters": len(dead)}
