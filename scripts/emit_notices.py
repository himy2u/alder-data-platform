"""Emit synthetic soft stress notices, the way an agent bank feed would send them.

Some notices arrive late, some correct an earlier notice, some retract one.
Synthetic data only. The same seed always gives the same notices.

Usage:
    python scripts/emit_notices.py --facilities 200 --seed 7
    python scripts/emit_notices.py --facilities 5 --stdout --delay 0.5
"""

from __future__ import annotations

import argparse
import hashlib
import json
import random
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

EVENT_TYPES = ["COVENANT_WAIVER", "PIK_ELECTION", "INTEREST_COVERAGE_BREACH"]
BASE = datetime(2026, 12, 1, tzinfo=UTC)
OPEN_END = "9999-12-31T00:00:00Z"


def iso(moment: datetime) -> str:
    return moment.strftime("%Y-%m-%dT%H:%M:%SZ")


def _hash(notice: dict) -> str:
    fields = {k: notice[k] for k in ("event_id", "facility_id", "action", "valid_from", "valid_to", "recorded_from")}
    return hashlib.sha256(json.dumps(fields, sort_keys=True).encode()).hexdigest()


def make_notices(facilities: int, seed: int) -> list[dict]:
    """Return notices ordered by arrival. Facility ids look like FAC-0001."""
    rng = random.Random(seed)
    raw: list[dict] = []
    event_no = 0
    for f in range(1, facilities + 1):
        facility_id = f"FAC-{f:04d}"
        for _ in range(rng.choice([0, 1, 1, 2, 3])):
            event_no += 1
            event_id = f"EVT-{event_no:05d}"
            event_type = rng.choice(EVENT_TYPES)
            valid_from = BASE + timedelta(days=rng.randint(0, 20), hours=rng.randint(0, 23))
            if event_type == "INTEREST_COVERAGE_BREACH":
                valid_to_text = OPEN_END
                valid_to = datetime(9999, 12, 31, tzinfo=UTC)
            else:
                valid_to = valid_from + timedelta(days=rng.randint(5, 30))
                valid_to_text = iso(valid_to)
            late = rng.random() < 0.3
            lag = timedelta(days=rng.randint(1, 9)) if late else timedelta(hours=rng.randint(0, 6))
            first_seen = valid_from + lag
            base = {"event_id": event_id, "facility_id": facility_id, "stress_event_type_id": event_type}
            chain = [dict(base, action="NEW", valid_from=iso(valid_from), valid_to=valid_to_text,
                          recorded_from=iso(first_seen))]
            last_seen = first_seen
            last_valid_from = valid_from
            if rng.random() < 0.25:
                last_seen = last_seen + timedelta(days=rng.randint(1, 5), hours=rng.randint(0, 5))
                last_valid_from = min(valid_from + timedelta(days=rng.randint(1, 3)), valid_to - timedelta(days=1))
                chain.append(dict(base, action="CORRECT", valid_from=iso(last_valid_from), valid_to=valid_to_text,
                                  recorded_from=iso(last_seen)))
            if rng.random() < 0.1:
                last_seen = last_seen + timedelta(days=rng.randint(1, 4), hours=rng.randint(0, 5))
                chain.append(dict(base, action="VOID", valid_from=None, valid_to=None, recorded_from=iso(last_seen)))
            for seq, notice in enumerate(chain, start=1):
                notice["source_seq_no"] = seq
            raw.extend(chain)
    raw.sort(key=lambda n: (n["recorded_from"], n["source_seq_no"], n["event_id"]))
    notices = []
    for number, notice in enumerate(raw, start=1):
        arrived = datetime.fromisoformat(notice["recorded_from"].replace("Z", "+00:00"))
        notices.append(dict(
            notice,
            source_notice_id=f"NTC-{number:06d}",
            tenant_id="TEN-001",
            data_owner_id="GP-001",
            source_system="SRC-A",
            batch_id=f"B-{arrived:%Y%m%d}",
            inserted_at=iso(arrived + timedelta(minutes=5)),
            record_hash=_hash(notice),
        ))
    return notices


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--facilities", type=int, default=50)
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--out", type=Path, default=Path("data/emitted/notices.jsonl"))
    parser.add_argument("--stdout", action="store_true", help="print one notice per line instead of writing a file")
    parser.add_argument("--delay", type=float, default=0.0, help="seconds to wait between notices (with --stdout)")
    args = parser.parse_args()
    if args.facilities < 1:
        sys.exit("--facilities must be 1 or more")
    notices = make_notices(args.facilities, args.seed)
    if args.stdout:
        for notice in notices:
            print(json.dumps(notice), flush=True)
            if args.delay:
                time.sleep(args.delay)
        return
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text("".join(json.dumps(n) + "\n" for n in notices))
    corrections = sum(n["action"] == "CORRECT" for n in notices)
    retractions = sum(n["action"] == "VOID" for n in notices)
    print(f"wrote {len(notices)} notices for {args.facilities} facilities to {args.out}")
    print(f"  {corrections} corrections, {retractions} retractions")


if __name__ == "__main__":
    main()
