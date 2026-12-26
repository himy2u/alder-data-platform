from datetime import datetime

NORMAL = "NORMAL"
WATCHLIST = "WATCHLIST"
WATCHLIST_HIGH_RISK = "WATCHLIST_HIGH_RISK"


def _t(value):
    return datetime.fromisoformat(value) if isinstance(value, str) else value


def _latest_loaded(rows, k):
    """Per event, the version that was on our screens at k: latest by recorded_from among rows loaded by k."""
    latest = {}
    for r in rows:
        if _t(r["inserted_at"]) > k:
            continue
        key = (r.get("tenant_id"), r["event_id"])
        rank = (_t(r["recorded_from"]), r.get("source_seq_no", 0))
        if key not in latest or rank > latest[key][0]:
            latest[key] = (rank, r)
    return [r for _, r in latest.values()]


def active_events(rows, facility_id, k, v, clock="recorded_from"):
    """Events in effect at v, as known at k.

    clock="recorded_from": what the source had recorded by k (default).
    clock="inserted_at": what we had loaded by k (the audit case, brief U5).
    """
    k, v = _t(k), _t(v)
    if clock == "inserted_at":
        candidates = _latest_loaded(rows, k)
    else:
        candidates = [r for r in rows if _t(r["recorded_from"]) <= k < _t(r["recorded_to"])]
    hits = []
    for r in candidates:
        in_effect = _t(r["valid_from"]) <= v < _t(r["valid_to"])
        if r["facility_id"] == facility_id and in_effect and r["change_type"] != "RETRACTION":
            hits.append(r)
    return hits


def status_for(events):
    count = len({e["event_id"] for e in events})
    if count == 0:
        return NORMAL
    if count <= 2:
        return WATCHLIST
    return WATCHLIST_HIGH_RISK


def daily_scan(rows, facility_ids, k):
    """Status of every facility in the facility list at knowledge time k, looking at the same moment."""
    k = _t(k)
    scan = []
    for facility_id in facility_ids:
        events = active_events(rows, facility_id, k, k)
        event_ids = sorted({e["event_id"] for e in events})
        scan.append({
            "snapshot_k": k,
            "facility_id": facility_id,
            "status": status_for(events),
            "active_event_count": len(event_ids),
            "event_ids": ",".join(event_ids),
        })
    return scan
