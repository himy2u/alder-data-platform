"""Row access by tenant and data owner, on Silver rows, on Gold rows and through the API."""
import pytest
from fastapi.testclient import TestClient

from edp.access import AccessScope, restrict
from edp.api import create_app
from edp.gold_model import read_star
from edp.lake import read_silver_iceberg
from edp.serve import status_counts, status_history, watchlist


def test_gold_fact_and_bridge_carry_tenant_and_owner(star_warehouse):
    star = read_star(star_warehouse)

    for table in ("fact", "bridge"):
        assert star[table], table
        assert all(r["tenant_id"] == "TEN-001" and r["data_owner_id"] for r in star[table]), table
    owners = {r["facility_id"]: r["data_owner_id"] for r in star["fact"]}
    assert owners == {"FAC-101": "GP-001", "FAC-102": "GP-001", "FAC-103": "GP-002"}


def test_silver_rows_are_restricted_by_tenant_and_owner(star_warehouse):
    silver = read_silver_iceberg(star_warehouse)

    assert restrict(silver, None) == silver
    assert restrict(silver, AccessScope("TEN-001")) == silver
    assert restrict(silver, AccessScope("TEN-999")) == []
    assert restrict(silver, AccessScope("TEN-001", frozenset({"GP-002"}))) == []


def test_serving_functions_hide_other_tenants_and_owners(star_warehouse):
    other_tenant = AccessScope("TEN-999")
    other_owner = AccessScope("TEN-001", frozenset({"GP-002"}))
    owner_one = AccessScope("TEN-001", frozenset({"GP-001"}))

    assert watchlist(star_warehouse, scope=other_tenant) == []
    assert watchlist(star_warehouse, scope=other_owner) == []
    assert status_counts(star_warehouse, scope=other_tenant) == {}
    assert status_history(star_warehouse, scope=other_tenant) == {}
    assert [r["facility_id"] for r in watchlist(star_warehouse, scope=owner_one)] == ["FAC-101"]
    assert set(status_history(star_warehouse, scope=other_owner)) == {"FAC-103"}


def test_the_api_applies_the_scope_from_the_request(star_warehouse):
    client = TestClient(create_app(star_warehouse))

    assert client.get("/watchlist").json() != []
    assert client.get("/watchlist", headers={"X-Tenant-Id": "TEN-999"}).json() == []
    assert client.get("/watchlist", headers={"X-Tenant-Id": "TEN-001", "X-Owner-Ids": "GP-002"}).json() == []
    ok = client.get("/watchlist", headers={"X-Tenant-Id": "TEN-001", "X-Owner-Ids": "GP-001"}).json()
    assert [r["facility_id"] for r in ok] == ["FAC-101"]


@pytest.mark.parametrize("path", ["/snapshots", "/watchlist", "/status-counts", "/status-history"])
def test_a_deployment_that_requires_a_scope_refuses_requests_without_one(star_warehouse, path):
    client = TestClient(create_app(star_warehouse, require_scope=True))

    assert client.get(path).status_code == 403
    assert client.get(path, headers={"X-Tenant-Id": "TEN-001"}).status_code == 200


@pytest.fixture
def two_tenant_warehouse(tmp_path):
    """Two tenants that reuse the same facility, event and notice ids, published into one warehouse."""
    import json
    from datetime import UTC, datetime
    from pathlib import Path

    import pyarrow as pa
    import pyarrow.parquet as pq

    from edp.gold_model import publish_star
    from edp.pipeline import run_lake

    one = [json.loads(line) for line in Path("tests/fixtures/brief_notices.jsonl").read_text().splitlines()]
    two = [dict(n, tenant_id="TEN-002", data_owner_id="GP-009") for n in one if n["facility_id"] == "FAC-101"]
    pq.write_table(pa.Table.from_pylist(one + two), tmp_path / "b.parquet")
    result = run_lake(tmp_path / "b.parquet", tmp_path / "wh", tmp_path / "dead.jsonl")
    assert result["status"] == "published"
    silver = read_silver_iceberg(tmp_path / "wh")
    seed_one = [json.loads(line) for line in Path("tests/fixtures/dim_facility_seed.jsonl").read_text().splitlines()]
    seed_two = [{"facility_id": "FAC-101", "borrower_name": "Other Tenant Borrower", "business_line": "PRIVATE_EQUITY",
                 "agent_bank": "Agent Bank Z", "tenant_id": "TEN-002", "data_owner_id": "GP-009"}]
    for day in (5, 10, 15):
        k = datetime(2026, 12, day, 12, 0, tzinfo=UTC)
        publish_star(silver, seed_one, k, tmp_path / "wh")
        publish_star(silver, seed_two, k, tmp_path / "wh")  # a second publish must not erase the first tenant
    return tmp_path / "wh"


def test_two_tenants_with_the_same_ids_keep_their_own_data(two_tenant_warehouse):
    one, two = AccessScope("TEN-001"), AccessScope("TEN-002")

    rows_one = watchlist(two_tenant_warehouse, scope=one)
    rows_two = watchlist(two_tenant_warehouse, scope=two)

    assert [r["facility_id"] for r in rows_one] == ["FAC-101"]
    assert [r["borrower_name"] for r in rows_one] == ["Borrower Alpha"]
    assert [r["borrower_name"] for r in rows_two] == ["Other Tenant Borrower"]
    assert [r["business_line"] for r in rows_two] == ["PRIVATE_EQUITY"]
    assert set(status_history(two_tenant_warehouse, scope=one)) == {"FAC-101", "FAC-102", "FAC-103"}
    assert set(status_history(two_tenant_warehouse, scope=two)) == {"FAC-101"}
    assert len(read_star(two_tenant_warehouse)["fact"]) == 3 * 3 + 3 * 1


def test_the_api_snapshots_and_defaults_follow_the_scope(two_tenant_warehouse):
    client = TestClient(create_app(two_tenant_warehouse))
    nobody = {"X-Tenant-Id": "TEN-999"}

    assert client.get("/snapshots", headers=nobody).json() == []
    assert client.get("/watchlist", headers=nobody).json() == []
    assert client.get("/status-counts", headers=nobody).json() == []
    assert len(client.get("/snapshots", headers={"X-Tenant-Id": "TEN-002"}).json()) == 3


def test_an_empty_owner_list_means_no_owners_not_all_owners(star_warehouse):
    client = TestClient(create_app(star_warehouse))

    rows = client.get("/watchlist", headers={"X-Tenant-Id": "TEN-001", "X-Owner-Ids": ""}).json()

    assert rows == []
