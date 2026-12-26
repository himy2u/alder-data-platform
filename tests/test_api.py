import pytest
from fastapi.testclient import TestClient

from edp.agent_tool import call_tool, tool_definitions
from edp.api import create_app


@pytest.fixture
def client(star_warehouse):
    return TestClient(create_app(star_warehouse))


def test_watchlist_defaults_to_latest_snapshot(client):
    rows = client.get("/watchlist").json()
    assert [(r["facility_id"], [e["event_name"] for e in r["events"]]) for r in rows] == [
        ("FAC-101", ["Covenant waiver", "Interest coverage breach"])]


def test_watchlist_at_an_earlier_snapshot_and_business_line_filter(client):
    both = client.get("/watchlist", params={"snapshot_k": "2026-12-10T12:00:00Z"}).json()
    assert [r["facility_id"] for r in both] == ["FAC-101", "FAC-102"]
    equity = client.get("/watchlist", params={"snapshot_k": "2026-12-10T12:00:00Z", "business_line": "PRIVATE_EQUITY"}).json()
    assert [r["facility_id"] for r in equity] == ["FAC-102"]


def test_unknown_snapshot_is_404_and_bad_business_line_is_422(client):
    missing = client.get("/watchlist", params={"snapshot_k": "2026-01-01T00:00:00Z"})
    assert missing.status_code == 404
    assert "list_snapshots" in missing.json()["detail"]
    assert client.get("/watchlist", params={"business_line": "CRYPTO"}).status_code == 422


def test_status_counts_and_history_shapes(client):
    counts = client.get("/status-counts", params={"snapshot_k": "2026-12-10T12:00:00Z"}).json()
    assert {(c["business_line"], c["status_label"], c["facilities"]) for c in counts} == {
        ("PRIVATE_DEBT", "Watchlist", 1), ("PRIVATE_DEBT", "Normal", 1), ("PRIVATE_EQUITY", "Watchlist", 1)}
    history = {h["facility_id"]: [s["status_label"] for s in h["statuses"]] for h in client.get("/status-history").json()}
    assert history["FAC-102"] == ["Normal", "Watchlist", "Normal"]


def test_every_endpoint_becomes_a_described_tool(client):
    tools = {t["name"]: t for t in tool_definitions(client.get("/openapi.json").json())}
    assert set(tools) == {"list_snapshots", "get_watchlist", "get_status_counts", "get_status_history"}
    assert all(t["description"] for t in tools.values())
    watchlist = tools["get_watchlist"]["input_schema"]
    assert set(watchlist["properties"]) == {"snapshot_k", "business_line"}
    assert watchlist["properties"]["business_line"]["enum"] == ["PRIVATE_DEBT", "PRIVATE_EQUITY"]
    assert watchlist["required"] == []


def test_a_tool_call_returns_what_the_api_returns_and_bad_calls_are_refused(client):
    openapi = client.get("/openapi.json").json()
    args = {"snapshot_k": "2026-12-10T12:00:00Z", "business_line": "PRIVATE_EQUITY"}
    result = call_tool(client, openapi, "get_watchlist", args)
    assert result["status_code"] == 200
    assert result["body"] == client.get("/watchlist", params=args).json()
    with pytest.raises(ValueError, match="unknown tool"):
        call_tool(client, openapi, "delete_everything", {})
    with pytest.raises(ValueError, match="does not accept"):
        call_tool(client, openapi, "get_watchlist", {"tenant_id": "TEN-002"})
