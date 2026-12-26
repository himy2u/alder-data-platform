import json

from edp.contract import check_notice, load_contract


def _read(path):
    return [json.loads(line) for line in open(path) if line.strip()]


def test_the_brief_notices_conform_to_the_contract():
    for notice in _read("tests/fixtures/brief_notices.jsonl"):
        assert check_notice(notice) == [], notice["source_notice_id"]


def test_a_broken_notice_is_named_by_field():
    notice = _read("tests/fixtures/two_notices.jsonl")[0]
    notice["action"] = "ERASE"
    del notice["facility_id"]

    problems = check_notice(notice)

    assert "facility_id is missing" in problems
    assert any(p.startswith("action must be one of") for p in problems)


def test_every_dead_letter_reason_in_the_code_has_a_rule_in_the_contract():
    reasons = {rule["dead_letter_reason"] for rule in load_contract()["rules"]}

    assert {"missing_event_id", "unknown_action", "invalid_valid_range", "notice_changed_on_resend"} <= reasons
