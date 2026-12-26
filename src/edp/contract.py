"""Check a notice against contracts/notice_feed.yaml. Returns the list of problems, empty when it conforms."""
from pathlib import Path

import yaml

CONTRACT = Path(__file__).resolve().parents[2] / "contracts" / "notice_feed.yaml"
PYTHON_TYPES = {"string": str, "integer": int, "timestamp": str}


def load_contract(path=CONTRACT):
    return yaml.safe_load(Path(path).read_text())


def check_notice(notice, contract=None):
    contract = contract or load_contract()
    problems = []
    for field in contract["fields"]:
        name, value = field["name"], notice.get(field["name"])
        if field["required"] and notice.get("action") in field.get("except_when_action", []):
            continue
        if value in (None, ""):
            if field["required"]:
                problems.append(f"{name} is missing")
            continue
        if not isinstance(value, PYTHON_TYPES[field["type"]]):
            problems.append(f"{name} should be {field['type']}")
        if "allowed" in field and value not in field["allowed"]:
            problems.append(f"{name} must be one of {field['allowed']}")
    return problems
