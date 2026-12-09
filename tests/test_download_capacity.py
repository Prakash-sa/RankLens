import unittest

from fastapi import HTTPException, Request

from ranklens_enterprise.download_capacity import DownloadCapacity, DownloadCapacityCleanup


class DownloadCapacityTests(unittest.IsolatedAsyncioTestCase):
    async def test_tenant_and_global_limits_and_exception_cleanup(self) -> None:
        capacity = DownloadCapacity(total=2, per_tenant=1)
        capacity.acquire(Request({"type": "http"}), "tenant-a")

        for tenant, allowed in (("tenant-a", False), ("tenant-b", True)):
            request = Request({"type": "http"})
            if allowed:
                capacity.acquire(request, tenant)
            else:
                with self.assertRaises(HTTPException) as error:
                    capacity.acquire(request, tenant)
                self.assertEqual(error.exception.status_code, 429)

        with self.assertRaises(HTTPException):
            capacity.acquire(Request({"type": "http"}), "tenant-c")
        capacity.release("tenant-b")

        async def failing_app(scope, receive, send):
            capacity.acquire(Request(scope), "tenant-c")
            raise OSError("response disconnected")

        async def unused(*args):
            self.fail("test app should not send or receive")

        middleware = DownloadCapacityCleanup(failing_app, capacity)
        with self.assertRaisesRegex(OSError, "disconnected"):
            await middleware({"type": "http"}, unused, unused)
        capacity.acquire(Request({"type": "http"}), "tenant-c")
        capacity.release("tenant-c")
        capacity.release("tenant-a")
