"""Bound buffered evidence downloads for the lifetime of the ASGI request."""

from threading import Lock

from fastapi import HTTPException, Request
from starlette.types import ASGIApp, Receive, Scope, Send


class DownloadCapacity:
    def __init__(self, total: int, per_tenant: int):
        if not 1 <= per_tenant <= total <= 32:
            raise ValueError("download limits must satisfy 1 <= per tenant <= total <= 32")
        self._total_limit = total
        self._tenant_limit = per_tenant
        self._active = 0
        self._tenants: dict[str, int] = {}
        self._lock = Lock()

    def acquire(self, request: Request, tenant: str) -> None:
        with self._lock:
            active = self._tenants.get(tenant, 0)
            if self._active >= self._total_limit or active >= self._tenant_limit:
                raise HTTPException(
                    status_code=429,
                    detail={"code": "evidence_download_capacity_exhausted"},
                    headers={"Retry-After": "1", "Cache-Control": "no-store"},
                )
            self._active += 1
            self._tenants[tenant] = active + 1
            request.state.evidence_download_tenant = tenant

    def release(self, tenant: str) -> None:
        with self._lock:
            self._active -= 1
            if self._tenants[tenant] == 1:
                del self._tenants[tenant]
            else:
                self._tenants[tenant] -= 1


class DownloadCapacityCleanup:
    def __init__(self, app: ASGIApp, capacity: DownloadCapacity):
        self.app = app
        self.capacity = capacity

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        try:
            await self.app(scope, receive, send)
        finally:
            if scope["type"] == "http":
                tenant = scope.get("state", {}).pop("evidence_download_tenant", None)
                if tenant is not None:
                    self.capacity.release(tenant)
