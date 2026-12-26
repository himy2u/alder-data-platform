"""Load emitted notices into Bronze and Silver, then show one late correction answered both ways.

Usage:
    python scripts/load_notices.py                       # reads data/emitted/notices.jsonl
    python scripts/load_notices.py --notices path.jsonl
Synthetic data only.
"""

from __future__ import annotations

import argparse
import shutil
import sys
from collections import Counter
from datetime import timedelta
from pathlib import Path

sys.path.insert(0, "src")
from edp.asof import active_events, daily_scan, status_for
from edp.lake import jsonl_to_parquet, read_silver_iceberg
from edp.pipeline import run_lake


def _ids(events):
    return ", ".join(sorted({e["event_id"] for e in events})) or "none"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--notices", type=Path, default=Path("data/emitted/notices.jsonl"))
    parser.add_argument("--workdir", type=Path, default=Path("data/emitted/lake"))
    args = parser.parse_args()
    if not args.notices.exists():
        sys.exit(f"{args.notices} not found. Run: task emit")

    shutil.rmtree(args.workdir, ignore_errors=True)
    args.workdir.mkdir(parents=True)
    jsonl_to_parquet(args.notices, args.workdir / "bronze.parquet")
    result = run_lake(args.workdir / "bronze.parquet", args.workdir / "warehouse", args.workdir / "dead_letter.jsonl")
    print(f"load result: {result}")
    if result["status"] != "published":
        sys.exit("batch held back (quarantined). See the quarantine folder next to the dead letter file.")

    silver = read_silver_iceberg(args.workdir / "warehouse")
    facilities = sorted({r["facility_id"] for r in silver})
    latest_k = max(r["recorded_from"] for r in silver)
    counts = Counter(row["status"] for row in daily_scan(silver, facilities, latest_k))
    print(f"\nStatus of the {len(facilities)} facilities that have events, as known on {latest_k:%Y-%m-%d %H:%M} UTC (all dates are synthetic):")
    for status in ("NORMAL", "WATCHLIST", "WATCHLIST_HIGH_RISK"):
        print(f"  {status:20} {counts.get(status, 0)}")

    corrections = [r for r in silver if r["change_type"] == "CORRECTION"]
    if not corrections:
        print("\nNo corrections in this data. Emit more facilities: task emit -- --facilities 200")
        return
    row = sorted(corrections, key=lambda r: (r["recorded_from"], r["event_id"]))[0]
    previous = next(r for r in silver if r["event_id"] == row["event_id"] and r["event_version"] == row["event_version"] - 1)
    about = previous["valid_from"]
    before = row["recorded_from"] - timedelta(minutes=1)
    after = row["recorded_from"] + timedelta(minutes=1)
    print(f"\nOne late correction: {row['event_id']} on {row['facility_id']}.")
    print(f"The notice at {row['recorded_from']:%Y-%m-%d %H:%M} UTC moved the event start from "
          f"{previous['valid_from']:%Y-%m-%d %H:%M} to {row['valid_from']:%Y-%m-%d %H:%M}.")
    print(f"Question: on {about:%Y-%m-%d %H:%M} UTC, which events were in effect for {row['facility_id']}?")
    for label, k in (("just before the correction", before), ("just after the correction", after)):
        events = active_events(silver, row["facility_id"], k, about)
        print(f"  as known {label} ({k:%Y-%m-%d %H:%M}): {status_for(events):20} events: {_ids(events)}")
    print("Both answers are right for their moment. A table that overwrites rows can only give the second.")


if __name__ == "__main__":
    main()
