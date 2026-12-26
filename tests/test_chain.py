import json

from edp.chain import build_chain, run, split_notices, write_dead_letters


def test_unknown_action_goes_to_dead_letter():
    notices = []
    with open("tests/fixtures/two_notices.jsonl") as f:
        for line in f:
            notices.append(json.loads(line))
    notices.reverse()
    notices[0]["action"] = "ZZZ"
    good, dead = split_notices(notices)
    assert len(good) == 1
    assert len(dead) == 1
    assert dead[0]["action"] == "ZZZ"

   
def test_two_notices_one_event():
    notices = []
    with open("tests/fixtures/two_notices.jsonl") as f:
        for line in f:
            notices.append(json.loads(line))
    notices.reverse()
    result = build_chain(notices)

    assert len(result) == 2
    assert result[0]["recorded_to"] == '2026-12-11T14:00:00Z'
    assert result[1]["recorded_to"] == '9999-12-31T00:00:00Z'

    assert result[0]["event_version"] == 1
    assert result[1]["event_version"] == 2


    assert result[0]["change_type"] == 'NEW'
    assert result[1]["change_type"] == 'CORRECTION'


def test_dead_letters_are_saved_with_a_reason(tmp_path):
    notices = []
    with open("tests/fixtures/two_notices.jsonl") as f:
        for line in f:
            notices.append(json.loads(line))
    notices[1]["action"] = "ZZZ"
    _good, dead = split_notices(notices)

    out_file = tmp_path / "dead_letter.jsonl"
    write_dead_letters(dead, out_file)

    lines = out_file.read_text().splitlines()
    assert len(lines) == 1
    saved = json.loads(lines[0])
    assert saved["source_notice_id"] == "NTC-0002"
    assert saved["reason"] == "unknown_action"


def test_run_end_to_end(tmp_path):
    silver = tmp_path / "silver.jsonl"
    dead = tmp_path / "dead.jsonl"

    run("tests/fixtures/two_notices.jsonl", silver, dead)

    assert len(silver.read_text().splitlines()) == 2
    assert len(dead.read_text().splitlines()) == 0


def test_run_end_to_end_with_one_bad_notice(tmp_path):
    bronze = tmp_path / "bronze.jsonl"
    silver = tmp_path / "silver.jsonl"
    dead = tmp_path / "dead.jsonl"

    notices = []
    with open("tests/fixtures/two_notices.jsonl") as f:
        for line in f:
            notices.append(json.loads(line))
    notices[1]["action"] = "ZZZ"
    with open(bronze, "w") as f:
        f.writelines(json.dumps(n) + "\n" for n in notices)

    run(bronze, silver, dead)

    silver_rows = [json.loads(x) for x in silver.read_text().splitlines()]
    dead_rows = [json.loads(x) for x in dead.read_text().splitlines()]
    assert len(silver_rows) == 1
    assert silver_rows[0]["source_notice_id"] == "NTC-0001"
    assert silver_rows[0]["recorded_to"] == "9999-12-31T00:00:00Z"
    assert len(dead_rows) == 1
    assert dead_rows[0]["source_notice_id"] == "NTC-0002"
