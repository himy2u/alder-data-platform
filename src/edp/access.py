"""Row access by tenant and data owner.

A scope says which tenant, and optionally which data owners inside it, a caller may see.
No scope means no restriction. The API applies a scope from the caller's request. A real deployment
must take the scope from a verified identity and deny by default (see the readiness checklist).
"""
from dataclasses import dataclass


@dataclass(frozen=True)
class AccessScope:
    tenant_id: str
    data_owner_ids: frozenset | None = None  # None means every owner in the tenant

    def allows(self, row):
        if row.get("tenant_id") != self.tenant_id:
            return False
        return self.data_owner_ids is None or row.get("data_owner_id") in self.data_owner_ids


def restrict(rows, scope):
    """Keep only the rows the scope allows. Works on Silver rows and on Gold rows."""
    return list(rows) if scope is None else [r for r in rows if scope.allows(r)]
