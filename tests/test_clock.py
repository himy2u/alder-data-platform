from edp.asof import active_events
from edp.chain import build_chain


def notice(nid, action, valid_from, recorded_from, inserted_at, seq):
    return {
        "source_notice_id": nid, "event_id": "EVT-1", "facility_id": "FAC-101", "tenant_id": "TEN-001",
        "valid_from": valid_from, "valid_to": "2026-12-31T00:00:00Z",
        "recorded_from": recorded_from, "inserted_at": inserted_at, "source_seq_no": seq, "action": action,
    }


# v2 was recorded by the source on Dec 11 08:00 but we only loaded it on Dec 12 09:00 (a late load)
ROWS = build_chain([
    notice("NTC-1", "NEW", "2026-12-01T00:00:00Z", "2026-12-09T10:00:00Z", "2026-12-09T10:05:00Z", 1),
    notice("NTC-2", "CORRECT", "2026-12-03T00:00:00Z", "2026-12-11T08:00:00Z", "2026-12-12T09:00:00Z", 2),
])
K = "2026-12-11T12:00:00+00:00"
V = "2026-12-02T12:00:00+00:00"


def test_source_clock_uses_the_version_the_source_had_recorded():
    assert active_events(ROWS, "FAC-101", K, V) == []


def test_load_clock_uses_the_version_that_was_on_our_screens():
    hits = active_events(ROWS, "FAC-101", K, V, clock="inserted_at")
    assert [r["event_version"] for r in hits] == [1]


def test_load_clock_sees_the_new_version_once_it_is_loaded():
    hits = active_events(ROWS, "FAC-101", "2026-12-12T10:00:00+00:00", "2026-12-05T12:00:00+00:00", clock="inserted_at")
    assert [r["event_version"] for r in hits] == [2]
