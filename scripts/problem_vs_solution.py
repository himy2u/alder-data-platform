"""The problem and the fix, side by side, on the brief's sample notices.

A table that overwrites rows keeps one row per event (the latest notice). It cannot answer
"what did we know on date K". The bitemporal Silver table keeps every version with two dates.
The expected answers come from the brief. Synthetic data only.
"""

from __future__ import annotations

import json
import shutil
import sys
from datetime import UTC, datetime
from pathlib import Path

sys.path.insert(0, "src")
from edp.asof import active_events, status_for
from edp.lake import jsonl_to_parquet, read_silver_iceberg
from edp.pipeline import run_lake

NOTICES = Path("tests/fixtures/brief_notices.jsonl")
WORK = Path("data/problem")
FACILITY = "FAC-101"

# (case, K = what we knew on, V = asking about, status the brief expects)
CASES = [
    ("Q1", "2026-12-05T12:00:00+00:00", "2026-12-03T12:00:00+00:00", "NORMAL"),
    ("Q5a", "2026-12-10T12:00:00+00:00", "2026-12-02T12:00:00+00:00", "WATCHLIST"),
    ("Q5b", "2026-12-12T12:00:00+00:00", "2026-12-02T12:00:00+00:00", "NORMAL"),
]


def parse(text: str) -> datetime:
    return datetime.fromisoformat(text.replace("Z", "+00:00")).astimezone(UTC)


def overwrite_table(notices: list[dict]) -> list[dict]:
    """What a table that overwrites rows holds: the last notice per event. A void removes the event."""
    latest: dict[str, dict] = {}
    for notice in sorted(notices, key=lambda n: (n["recorded_from"], n["source_seq_no"])):
        latest[notice["event_id"]] = notice
    return [n for n in latest.values() if n["action"] != "VOID"]


def overwrite_status(rows: list[dict], v: datetime) -> str:
    active = [r for r in rows if r["facility_id"] == FACILITY and parse(r["valid_from"]) <= v < parse(r["valid_to"])]
    return status_for([{"event_id": r["event_id"]} for r in active])


def main() -> None:
    notices = [json.loads(line) for line in NOTICES.read_text().splitlines()]
    shutil.rmtree(WORK, ignore_errors=True)
    WORK.mkdir(parents=True)
    jsonl_to_parquet(NOTICES, WORK / "bronze.parquet")
    result = run_lake(WORK / "bronze.parquet", WORK / "warehouse", WORK / "dead_letter.jsonl")
    if result["status"] != "published":
        sys.exit(f"unexpected load result: {result}")
    silver = read_silver_iceberg(WORK / "warehouse")
    flat = overwrite_table(notices)

    print(f"Facility {FACILITY}. Same question each row: which events were in effect on day V, as known on day K?\n")
    print(f"{'case':5} {'K (knew on)':12} {'V (about)':10} {'overwrite table':16} {'bitemporal':16} {'brief expects':14} verdict")
    wrong = 0
    for name, k, v, expected in CASES:
        k_dt, v_dt = parse(k), parse(v)
        flat_status = overwrite_status(flat, v_dt)
        ours = status_for(active_events(silver, FACILITY, k_dt, v_dt))
        verdict = ("overwrite table WRONG" if flat_status != expected else "both right") if ours == expected else "BITEMPORAL WRONG"
        wrong += flat_status != expected
        if ours != expected:
            sys.exit(f"{name}: bitemporal answer {ours} does not match the brief ({expected})")
        print(f"{name:5} {k[5:10]:12} {v[5:10]:10} {flat_status:16} {ours:16} {expected:14} {verdict}")
    print(f"\nThe overwrite table gets {wrong} of {len(CASES)} wrong. The bitemporal table matches the brief on all {len(CASES)}.")
    print("Why: the waiver notice arrived on Dec 09 and was corrected on Dec 11. Overwriting keeps only the last state.")


if __name__ == "__main__":
    main()
