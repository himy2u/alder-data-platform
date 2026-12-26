"""Questions the business asks of Gold. Each function is one contract that an API or an agent tool can call.

The same questions can run as SQL in Trino over the same Iceberg tables.
"""
from edp.gold_model import read_star


def snapshots(warehouse):
    return sorted({r["snapshot_k"] for r in read_star(warehouse)["fact"]})


def facility_status(warehouse, snapshot_k):
    """Every facility at snapshot_k with its status and events, worst first. Normal facilities included."""
    star = read_star(warehouse)
    facilities = {f["facility_id"]: f for f in star["facility"]}
    statuses = {s["status"]: s for s in star["status"]}
    types = {t["stress_event_type_id"]: t for t in star["event_type"]}
    events = {}
    for b in star["bridge"]:
        if b["snapshot_k"] == snapshot_k:
            events.setdefault(b["facility_id"], []).append(
                {"event_id": b["event_id"], "event_name": types[b["stress_event_type_id"]]["name"]})
    rows = []
    for f in star["fact"]:
        if f["snapshot_k"] != snapshot_k:
            continue
        fac, st = facilities[f["facility_id"]], statuses[f["status"]]
        rows.append({
            "snapshot_k": snapshot_k,
            "facility_id": f["facility_id"],
            "borrower_name": fac["borrower_name"],
            "business_line": fac["business_line"],
            "status": f["status"],
            "status_label": st["status_label"],
            "sort_order": st["sort_order"],
            "active_event_count": f["active_event_count"],
            "events": sorted(events.get(f["facility_id"], []), key=lambda e: e["event_id"]),
        })
    return sorted(rows, key=lambda r: (-r["sort_order"], r["facility_id"]))


def watchlist(warehouse, snapshot_k=None, business_line=None):
    """Facilities that need closer watching at snapshot_k (latest if not given), worst first."""
    snapshot_k = snapshot_k or snapshots(warehouse)[-1]
    rows = [r for r in facility_status(warehouse, snapshot_k) if r["status"] != "NORMAL"]
    if business_line:
        rows = [r for r in rows if r["business_line"] == business_line]
    return rows


def status_counts(warehouse, snapshot_k=None):
    """Number of facilities per business line and status label at snapshot_k."""
    snapshot_k = snapshot_k or snapshots(warehouse)[-1]
    counts = {}
    for r in facility_status(warehouse, snapshot_k):
        key = (r["business_line"], r["status_label"])
        counts[key] = counts.get(key, 0) + 1
    return counts


def status_history(warehouse):
    """Status label per facility for every snapshot, oldest first."""
    history = {}
    for k in snapshots(warehouse):
        for r in facility_status(warehouse, k):
            history.setdefault(r["facility_id"], {"borrower_name": r["borrower_name"], "by_snapshot": {}})
            history[r["facility_id"]]["by_snapshot"][k] = r["status_label"]
    return history
