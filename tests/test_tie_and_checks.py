from edp.asof import active_events
from edp.chain import build_chain, check_chains


def mk(nid, seq, action, recorded_from="2026-12-09T10:00:00Z"):
    return {
        "source_notice_id": nid, "event_id": "EVT-1", "facility_id": "FAC-101",
        "valid_from": "2026-12-01T00:00:00Z", "valid_to": "2026-12-31T00:00:00Z",
        "recorded_from": recorded_from, "source_seq_no": seq, "action": action,
        "tenant_id": "TEN-001",
    }


def test_equal_recorded_from_keeps_both_and_earlier_one_has_empty_range():
    rows = build_chain([mk("NTC-B", 2, "CORRECT"), mk("NTC-A", 1, "NEW")])

    assert [r["source_notice_id"] for r in rows] == ["NTC-A", "NTC-B"]
    assert rows[0]["recorded_to"] == rows[0]["recorded_from"]
    check_chains(rows)

    hit = active_events(rows, "FAC-101", "2026-12-09T10:00:00Z", "2026-12-05T00:00:00Z")
    assert [r["event_version"] for r in hit] == [2]
