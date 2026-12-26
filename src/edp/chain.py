import json
from itertools import pairwise
from pathlib import Path

ACTION_TO_CHANGE_TYPE = {'NEW': 'NEW', 'CORRECT': 'CORRECTION', 'VOID': 'RETRACTION'}
OPEN_END = '9999-12-31T00:00:00Z'


def _order(notice):
    return (notice["recorded_from"], notice.get("source_seq_no", 0))


def build_chain(notices):
    ordered = sorted(notices, key=_order)
    for i, notice in enumerate(ordered):
        notice["event_version"] = i + 1
        notice["change_type"] = ACTION_TO_CHANGE_TYPE[notice["action"]]
        if notice["change_type"] == "RETRACTION":
            notice["valid_from"] = ordered[i - 1]["valid_from"]
            notice["valid_to"] = ordered[i - 1]["valid_to"]
        if i + 1 < len(ordered):
            notice["recorded_to"] = ordered[i + 1]["recorded_from"]
        else:
            notice["recorded_to"] = OPEN_END
    return ordered


def _first_problem(notice):
    if not notice.get("event_id"):
        return "missing_event_id"
    if notice.get("action") not in ACTION_TO_CHANGE_TYPE:
        return "unknown_action"
    if notice["action"] != "VOID":
        valid_from, valid_to = notice.get("valid_from"), notice.get("valid_to")
        if not valid_from or not valid_to or valid_from >= valid_to:
            return "invalid_valid_range"
    return None


def split_notices(notices):
    good, dead, seen = [], [], {}
    for notice in notices:
        problem = _first_problem(notice)
        notice_id = (notice.get("tenant_id"), notice.get("source_notice_id")) if notice.get("source_notice_id") else None
        if problem is None and notice_id:
            if notice_id in seen:
                if seen[notice_id] == notice.get("record_hash"):
                    continue
                problem = "notice_changed_on_resend"
            else:
                seen[notice_id] = notice.get("record_hash")
        if problem:
            dead.append(dict(notice, reason=problem))
        else:
            good.append(notice)
    return good, dead


def split_orphan_retractions(good):
    keep, dead = [], []
    for chain in group_by_event(good).values():
        chain = sorted(chain, key=_order)
        while chain and ACTION_TO_CHANGE_TYPE[chain[0]["action"]] == "RETRACTION":
            dead.append(dict(chain.pop(0), reason="void_without_earlier_version"))
        keep.extend(chain)
    return keep, dead


def write_dead_letters(dead, path):
    path = Path(path)
    existing = set()
    if path.exists():
        for line in path.read_text().splitlines():
            row = json.loads(line)
            existing.add((row.get("source_notice_id"), row["reason"]))
    with open(path, "a") as f:
        for notice in dead:
            key = (notice.get("source_notice_id"), notice["reason"])
            if key in existing:
                continue
            existing.add(key)
            f.write(json.dumps(notice) + "\n")


def run(bronze_path, silver_path, dead_path):
    notices = []
    with open(bronze_path) as f:
        for line in f:
            notices.append(json.loads(line))

    good, dead = split_notices(notices)
    silver_rows = build_chain(good)
    write_dead_letters(dead, dead_path)

    with open(silver_path, "w") as f:
        f.writelines(json.dumps(row) + "\n" for row in silver_rows)


def group_by_event(notices):
    groups = {}
    for notice in notices:
        key = (notice["tenant_id"], notice["event_id"])
        groups.setdefault(key, []).append(notice)
    return groups


def check_chains(rows):
    seen = set()
    for row in rows:
        notice_key = (row.get("tenant_id"), row.get("source_notice_id"))
        if notice_key in seen:
            raise ValueError(f"duplicate notice id {notice_key}")
        seen.add(notice_key)
    for key, chain in group_by_event(rows).items():
        chain = sorted(chain, key=_order)
        open_rows = [r for r in chain if r["recorded_to"] == OPEN_END]
        if len(open_rows) != 1:
            raise ValueError(f"{key}: expected exactly 1 open row, found {len(open_rows)}")
        for earlier, later in pairwise(chain):
            if earlier["recorded_to"] != later["recorded_from"]:
                raise ValueError(f"{key}: gap between version {earlier['event_version']} and {later['event_version']}")
