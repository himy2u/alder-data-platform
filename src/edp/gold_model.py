"""Gold star schema over the status snapshot.

fact    gold.fct_facility_status_daily   one row per facility per snapshot_k (built in lake.py)
bridge  gold.bridge_status_event        one row per facility, snapshot_k and active event
dims    gold.dim_facility, gold.dim_status, gold.dim_stress_event_type

The fact and the bridge carry tenant_id and data_owner_id, copied from dim_facility, so row access can be applied to them.
Facility attributes are a synthetic stand-in. The real source of facility reference data is not known yet.
"""
from edp.asof import NORMAL, WATCHLIST, WATCHLIST_HIGH_RISK, active_events, daily_scan
from edp.lake import read_table_rows, replace_rows, write_gold_snapshot

BRIDGE_TABLE = "gold.bridge_status_event"
DIM_FACILITY = "gold.dim_facility"
DIM_STATUS = "gold.dim_status"
DIM_EVENT_TYPE = "gold.dim_stress_event_type"

# min_events and max_events must agree with asof.status_for. A test enforces it.
STATUS_ROWS = [
    {"status": NORMAL, "status_label": "Normal", "rule": "0 events in effect", "min_events": 0, "max_events": 0, "sort_order": 0},
    {"status": WATCHLIST, "status_label": "Watchlist", "rule": "1 to 2 events in effect", "min_events": 1, "max_events": 2, "sort_order": 1},
    {"status": WATCHLIST_HIGH_RISK, "status_label": "Watchlist - High Risk", "rule": "3 or more events in effect", "min_events": 3, "max_events": None, "sort_order": 2},
]

EVENT_TYPE_ROWS = [
    {"stress_event_type_id": "COVENANT_WAIVER", "name": "Covenant waiver", "description": "The borrower asks to skip a loan condition"},
    {"stress_event_type_id": "PIK_ELECTION", "name": "PIK election", "description": "The borrower pays interest with more debt instead of cash"},
    {"stress_event_type_id": "INTEREST_COVERAGE_BREACH", "name": "Interest coverage breach", "description": "Earnings fall below 1.25 times the interest due"},
]


def build_bridge(silver, facility_ids, k):
    rows = []
    for facility_id in facility_ids:
        for event in sorted(active_events(silver, facility_id, k, k), key=lambda e: e["event_id"]):
            rows.append({
                "snapshot_k": k,
                "facility_id": facility_id,
                "event_id": event["event_id"],
                "stress_event_type_id": event["stress_event_type_id"],
            })
    return rows


def publish_star(silver, facility_seed, k, warehouse):
    """Publish dimensions, the bridge and then the fact for one snapshot_k. Safe to rerun.

    Iceberg commits one table at a time. The bridge goes first so a reader who finds a fact row
    always finds its events.
    """
    tenants = {f["tenant_id"] for f in facility_seed}
    if len(tenants) != 1:
        raise ValueError("publish_star takes the facilities of one tenant at a time")
    tenant = tenants.pop()
    silver = [r for r in silver if r.get("tenant_id") == tenant]
    facility_ids = [f["facility_id"] for f in facility_seed]
    owner = {f["facility_id"]: {"tenant_id": f["tenant_id"], "data_owner_id": f["data_owner_id"]} for f in facility_seed}
    replace_rows(DIM_FACILITY, facility_seed, warehouse, key="tenant_id")
    replace_rows(DIM_STATUS, STATUS_ROWS, warehouse)
    replace_rows(DIM_EVENT_TYPE, EVENT_TYPE_ROWS, warehouse)
    bridge = [dict(row, **owner[row["facility_id"]]) for row in build_bridge(silver, facility_ids, k)]
    replace_rows(BRIDGE_TABLE, bridge, warehouse, key=["snapshot_k", "tenant_id"])
    scan = [dict(row, **owner[row["facility_id"]]) for row in daily_scan(silver, facility_ids, k)]
    write_gold_snapshot(scan, warehouse)


def read_star(warehouse):
    return {
        "facility": read_table_rows(DIM_FACILITY, warehouse),
        "status": read_table_rows(DIM_STATUS, warehouse),
        "event_type": read_table_rows(DIM_EVENT_TYPE, warehouse),
        "bridge": read_table_rows(BRIDGE_TABLE, warehouse),
        "fact": read_table_rows("gold.fct_facility_status_daily", warehouse),
    }
