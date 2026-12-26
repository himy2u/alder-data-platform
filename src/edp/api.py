"""HTTP contract over the Gold serving functions. The OpenAPI document it publishes is also the agent tool contract."""
from datetime import UTC, datetime
from typing import Annotated, Literal

from fastapi import FastAPI, HTTPException, Query, Request
from pydantic import BaseModel

from edp import serve
from edp.access import AccessScope

BusinessLine = Literal["PRIVATE_DEBT", "PRIVATE_EQUITY"]


class Event(BaseModel):
    event_id: str
    event_name: str


class WatchlistRow(BaseModel):
    snapshot_k: datetime
    facility_id: str
    borrower_name: str
    business_line: str
    status: str
    status_label: str
    active_event_count: int
    events: list[Event]


class StatusCount(BaseModel):
    business_line: str
    status_label: str
    facilities: int


class SnapshotStatus(BaseModel):
    snapshot_k: datetime
    status_label: str


class FacilityHistory(BaseModel):
    facility_id: str
    borrower_name: str
    statuses: list[SnapshotStatus]


def create_app(warehouse, require_scope=False):
    app = FastAPI(title="Loan stress watchlist", version="0.1.0",
                  description="Synthetic sample data. Status of each loan facility as known at a daily snapshot.")

    def scope_of(request: Request):
        """Scope from the X-Tenant-Id and X-Owner-Ids headers. A stand-in for verified identity claims."""
        tenant = request.headers.get("x-tenant-id")
        if not tenant:
            if require_scope:
                raise HTTPException(403, "A tenant scope is required.")
            return None
        owners = request.headers.get("x-owner-ids")
        ids = frozenset(o.strip() for o in owners.split(",") if o.strip()) if owners is not None else None
        return AccessScope(tenant, ids)

    def resolve_snapshot(snapshot_k, scope=None):
        known = serve.snapshots(warehouse, scope)
        if snapshot_k is None:
            return known[-1] if known else None
        if snapshot_k.tzinfo is None:
            snapshot_k = snapshot_k.replace(tzinfo=UTC)
        if snapshot_k not in known:
            raise HTTPException(404, f"No snapshot at {snapshot_k.isoformat()}. Call list_snapshots for the available times.")
        return snapshot_k

    @app.get("/snapshots", operation_id="list_snapshots", response_model=list[datetime])
    def list_snapshots(request: Request):
        """List the daily snapshot times that exist, oldest first."""
        return serve.snapshots(warehouse, scope_of(request))

    @app.get("/watchlist", operation_id="get_watchlist", response_model=list[WatchlistRow])
    def get_watchlist(
        request: Request,
        snapshot_k: Annotated[datetime | None, Query(description="Snapshot time, ISO 8601. Latest if omitted.")] = None,
        business_line: Annotated[BusinessLine | None, Query(description="Only this business line.")] = None,
    ):
        """Loan facilities that need closer watching at a snapshot, worst first, with the stress events behind each status."""
        scope = scope_of(request)
        return serve.watchlist(warehouse, resolve_snapshot(snapshot_k, scope), business_line, scope)

    @app.get("/status-counts", operation_id="get_status_counts", response_model=list[StatusCount])
    def get_status_counts(
        request: Request,
        snapshot_k: Annotated[datetime | None, Query(description="Snapshot time, ISO 8601. Latest if omitted.")] = None,
    ):
        """Number of facilities per business line and status at a snapshot."""
        scope = scope_of(request)
        counts = serve.status_counts(warehouse, resolve_snapshot(snapshot_k, scope), scope)
        return [{"business_line": bl, "status_label": label, "facilities": n} for (bl, label), n in sorted(counts.items())]

    @app.get("/status-history", operation_id="get_status_history", response_model=list[FacilityHistory])
    def get_status_history(request: Request):
        """Status of every facility at every snapshot, oldest first."""
        history = serve.status_history(warehouse, scope_of(request))
        return [{"facility_id": fac, "borrower_name": h["borrower_name"],
                 "statuses": [{"snapshot_k": k, "status_label": label} for k, label in sorted(h["by_snapshot"].items())]}
                for fac, h in sorted(history.items())]

    return app
