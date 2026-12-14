from __future__ import annotations

import base64
import gzip
import hashlib
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from threading import Event

from anyio import to_thread

from fastapi.testclient import TestClient

from ranklens_enterprise.api import create_app
from ranklens_enterprise.database import (
    AttemptGeneration,
    AttemptRecord,
    EvidenceDownloadAudit,
    EvidenceExportGrant,
    IntegrityIncident,
    IntegrityNotification,
    IntegrityNotificationRedrive,
    ObjectGcCandidate,
    ReportHead,
    ReportRevision,
    SchedulerObservation,
    assert_schema_ready,
    build_engine,
    build_session_factory,
    initialize_schema,
)
from ranklens_enterprise.parquet import ParquetSegment, build_normalized_parquet
from ranklens_enterprise.settings import MachineCredential, MachinePrincipal, Settings
from ranklens_enterprise.storage import LocalObjectStore


class EnterpriseApiTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        root = Path(self.temporary.name)
        self.object_root = root / "objects"
        self.database_url = f"sqlite:///{root / 'catalog.sqlite3'}"
        self.token = "test-token-with-at-least-24-characters"
        self.ingest_token = "ingest-only-token-with-at-least-24-characters"
        self.read_token = "read-only-token-with-at-least-24-characters"
        self.retention_token = "retention-admin-token-with-at-least-24-characters"
        self.security_token = "security-admin-token-with-at-least-24-characters"
        self.integrity_token = "integrity-admin-token-with-at-least-24-characters"
        self.evidence_token = "evidence-download-token-with-at-least-24-characters"
        self.evidence_approval_token = "evidence-approval-token-with-at-least-24-characters"
        self.dual_evidence_token = "dual-evidence-token-with-at-least-24-characters"
        self.other_tenant_token = "other-tenant-token-with-at-least-24-characters"
        self.other_integrity_token = "other-integrity-token-with-at-least-24-characters"
        self.other_evidence_token = "other-evidence-token-with-at-least-24-characters"
        self.other_evidence_approval_token = "other-approval-token-with-at-least-24-characters"
        settings = Settings(
            database_url=self.database_url,
            object_root=self.object_root,
            machine_credentials=(
                self.credential(self.token, "test-full", {"segments:write", "telemetry:read"}),
                self.credential(self.ingest_token, "test-ingest", {"segments:write"}),
                self.credential(self.read_token, "test-read", {"telemetry:read"}),
                self.credential(
                    self.retention_token, "test-retention", {"retention:admin"}
                ),
                self.credential(
                    self.security_token, "test-security", {"credentials:revoke"}
                ),
                self.credential(
                    self.integrity_token, "test-integrity", {"integrity:admin"}
                ),
                self.credential(
                    self.evidence_token,
                    "test-evidence",
                    {"telemetry:read", "evidence:download"},
                ),
                self.credential(
                    self.evidence_approval_token,
                    "test-evidence-approver",
                    {"telemetry:read", "evidence:approve"},
                ),
                self.credential(
                    self.dual_evidence_token,
                    "test-dual-evidence",
                    {"telemetry:read", "evidence:approve", "evidence:download"},
                ),
                self.credential(
                    self.other_tenant_token,
                    "other-tenant-agent",
                    {"segments:write"},
                    tenant_id="tenant-b",
                ),
                self.credential(
                    self.other_integrity_token,
                    "other-integrity",
                    {"integrity:admin"},
                    tenant_id="tenant-b",
                ),
                self.credential(
                    self.other_evidence_token,
                    "other-evidence",
                    {"evidence:download"},
                    tenant_id="tenant-b",
                ),
                self.credential(
                    self.other_evidence_approval_token,
                    "other-evidence-approver",
                    {"evidence:approve"},
                    tenant_id="tenant-b",
                ),
            ),
            bootstrap_schema=True,
        )
        self.app = create_app(settings)
        self.download_sending = Event()
        self.release_download = Event()

        async def hold_download_body(scope, receive, send):
            async def paused_send(message):
                if (message["type"] == "http.response.body"
                        and message.get("body", b"").startswith(b'{"coverage_status"')):
                    self.download_sending.set()
                    if not await to_thread.run_sync(self.release_download.wait, 10):
                        raise TimeoutError("test did not release the download body")
                await send(message)

            await self.app(scope, receive, paused_send)

        self.client_context = TestClient(hold_download_body)
        self.client = self.client_context.__enter__()

    @staticmethod
    def credential(
        token: str,
        credential_id: str,
        permissions: set[str],
        *,
        tenant_id: str = "tenant-a",
    ) -> MachineCredential:
        return MachineCredential(
            token_sha256=hashlib.sha256(token.encode("utf-8")).hexdigest(),
            principal=MachinePrincipal(
                tenant_id,
                frozenset({"cluster-a"}),
                credential_id,
                frozenset(permissions),
            ),
        )

    def tearDown(self) -> None:
        self.client_context.__exit__(None, None, None)
        self.temporary.cleanup()

    def test_integrity_incidents_are_isolated_and_resolved_by_dedicated_admin(self) -> None:
        now = datetime(2026, 10, 19, 12, 0, tzinfo=timezone.utc)
        engine = build_engine(self.database_url)
        sessions = build_session_factory(engine)
        with sessions.begin() as session:
            session.add(ObjectGcCandidate(
                candidate_id="00000000-0000-0000-0000-000000000091",
                object_key="v2/operator-review.segment", payload_sha256="a" * 64,
                state="failed", not_before=now, attempts=1,
                last_error="referenced object missing", created_at=now, completed_at=now,
            ))
            session.add(IntegrityIncident(
                incident_id="00000000-0000-0000-0000-000000000092",
                candidate_id="00000000-0000-0000-0000-000000000091",
                tenant_id="tenant-a", cluster_id="cluster-a", attempt_id="attempt-1",
                object_key="v2/operator-review.segment", payload_sha256="a" * 64,
                category="missing", state="open", details="referenced object missing",
                occurrences=1, first_detected_at=now, last_detected_at=now,
                resolved_at=None, resolved_by_credential_id=None, resolution=None,
            ))
            session.add(IntegrityNotification(
                notification_id="00000000-0000-0000-0000-000000000093",
                incident_id="00000000-0000-0000-0000-000000000092",
                tenant_id="tenant-a", cluster_id="cluster-a", occurrence=1,
                event_type="integrity.incident.detected", payload_json="{}",
                state="failed", attempts=8, next_attempt_at=now,
                lease_owner=None, lease_generation=8, lease_expires_at=None,
                last_error="paging provider unavailable", created_at=now,
                delivered_at=None,
            ))
        engine.dispose()

        forbidden = self.client.get(
            "/v1/integrity-incidents?cluster_id=cluster-a",
            headers={"Authorization": f"Bearer {self.read_token}"},
        )
        self.assertEqual(forbidden.status_code, 403)
        listed = self.client.get(
            "/v1/integrity-incidents?cluster_id=cluster-a",
            headers={"Authorization": f"Bearer {self.integrity_token}"},
        )
        self.assertEqual(listed.status_code, 200)
        self.assertEqual(len(listed.json()), 1)
        self.assertEqual(listed.json()[0]["state"], "open")
        isolated = self.client.get(
            "/v1/integrity-incidents?cluster_id=cluster-a",
            headers={"Authorization": f"Bearer {self.other_integrity_token}"},
        )
        self.assertEqual(isolated.status_code, 200)
        self.assertEqual(isolated.json(), [])
        resolved = self.client.post(
            "/v1/integrity-incidents/00000000-0000-0000-0000-000000000092/resolution?cluster_id=cluster-a",
            headers={"Authorization": f"Bearer {self.integrity_token}"},
            json={"reason": "catalog reference removed after incident review"},
        )
        self.assertEqual(resolved.status_code, 200)
        self.assertEqual(resolved.json()["state"], "resolved")
        self.assertEqual(resolved.json()["resolved_by_credential_id"], "test-integrity")
        self.assertEqual(
            self.client.get(
                "/v1/integrity-incidents?cluster_id=cluster-a",
                headers={"Authorization": f"Bearer {self.integrity_token}"},
            ).json(),
            [],
        )
        notification_forbidden = self.client.get(
            "/v1/integrity-notifications?cluster_id=cluster-a",
            headers={"Authorization": f"Bearer {self.read_token}"},
        )
        self.assertEqual(notification_forbidden.status_code, 403)
        notifications = self.client.get(
            "/v1/integrity-notifications?cluster_id=cluster-a",
            headers={"Authorization": f"Bearer {self.integrity_token}"},
        )
        self.assertEqual(notifications.status_code, 200)
        self.assertEqual(len(notifications.json()), 1)
        self.assertEqual(notifications.json()[0]["attempts"], 8)
        failed_summary = self.client.get(
            "/v1/integrity-notifications/summary?cluster_id=cluster-a",
            headers={"Authorization": f"Bearer {self.integrity_token}"},
        )
        self.assertEqual(failed_summary.status_code, 200)
        self.assertEqual(failed_summary.json()["status"], "failed")
        self.assertEqual(failed_summary.json()["failed_count"], 1)
        self.assertEqual(failed_summary.json()["pending_count"], 1)
        self.assertEqual(failed_summary.json()["max_attempts"], 8)
        self.assertGreaterEqual(
            failed_summary.json()["oldest_outstanding_age_seconds"], 0
        )
        isolated_notifications = self.client.get(
            "/v1/integrity-notifications?cluster_id=cluster-a",
            headers={"Authorization": f"Bearer {self.other_integrity_token}"},
        )
        self.assertEqual(isolated_notifications.status_code, 200)
        self.assertEqual(isolated_notifications.json(), [])
        isolated_summary = self.client.get(
            "/v1/integrity-notifications/summary?cluster_id=cluster-a",
            headers={"Authorization": f"Bearer {self.other_integrity_token}"},
        )
        self.assertEqual(isolated_summary.status_code, 200)
        self.assertEqual(isolated_summary.json()["status"], "idle")
        self.assertEqual(isolated_summary.json()["total_count"], 0)
        redrive_url = (
            "/v1/integrity-notifications/00000000-0000-0000-0000-000000000093/"
            "redrive?cluster_id=cluster-a"
        )
        redriven = self.client.post(
            redrive_url,
            headers={"Authorization": f"Bearer {self.integrity_token}"},
            json={"reason": "provider route restored"},
        )
        self.assertEqual(redriven.status_code, 200)
        self.assertEqual(redriven.json()["state"], "pending")
        self.assertEqual(redriven.json()["attempts"], 0)
        degraded_summary = self.client.get(
            "/v1/integrity-notifications/summary?cluster_id=cluster-a",
            headers={"Authorization": f"Bearer {self.integrity_token}"},
        )
        self.assertEqual(degraded_summary.status_code, 200)
        self.assertEqual(degraded_summary.json()["status"], "degraded")
        self.assertEqual(degraded_summary.json()["pending_count"], 2)
        replay = self.client.post(
            redrive_url,
            headers={"Authorization": f"Bearer {self.integrity_token}"},
            json={"reason": "provider route restored"},
        )
        self.assertEqual(replay.status_code, 200)
        conflict = self.client.post(
            redrive_url,
            headers={"Authorization": f"Bearer {self.integrity_token}"},
            json={"reason": "different operator decision"},
        )
        self.assertEqual(conflict.status_code, 409)
        engine = build_engine(self.database_url)
        sessions = build_session_factory(engine)
        with sessions() as session:
            self.assertEqual(
                session.query(IntegrityNotificationRedrive).count(), 1
            )
        engine.dispose()

    @staticmethod
    def request_body() -> dict:
        payload = b'{"record":"one"}\n'
        return {
            "envelope_major": 2,
            "cluster_id": "cluster-a",
            "attempt_id": "attempt-1",
            "producer_id": "node-agent-1",
            "transport_epoch": "epoch-1",
            "stream_id": "rank-summary",
            "first_sequence": 0,
            "last_sequence": 0,
            "record_count": 1,
            "deletion_generation": 0,
            "compression": "identity",
            "content_type": "application/x-ndjson",
            "expanded_size_bytes": len(payload),
            "payload_sha256": hashlib.sha256(payload).hexdigest(),
            "payload_base64": base64.b64encode(payload).decode("ascii"),
        }

    def test_health_is_public_but_receipts_require_machine_auth(self) -> None:
        health = self.client.get("/healthz")
        unauthorized = self.client.post("/v1/segments", json=self.request_body())

        self.assertEqual(health.status_code, 200)
        self.assertEqual(health.json()["status"], "ok")
        self.assertEqual(unauthorized.status_code, 401)
        self.assertEqual(unauthorized.headers["cache-control"], "no-store")
        self.assertIn("x-request-id", unauthorized.headers)

    def test_admission_replay_and_tenant_scoped_receipt_api(self) -> None:
        headers = {"authorization": f"Bearer {self.token}", "x-request-id": "request-1"}

        first = self.client.post("/v1/segments", json=self.request_body(), headers=headers)
        replay = self.client.post("/v1/segments", json=self.request_body(), headers=headers)

        self.assertEqual(first.status_code, 201)
        self.assertEqual(replay.status_code, 201)
        self.assertFalse(first.json()["replayed"])
        self.assertTrue(replay.json()["replayed"])
        self.assertEqual(first.json()["receipt_id"], replay.json()["receipt_id"])
        receipt = self.client.get(
            f"/v1/receipts/{first.json()['receipt_id']}", headers=headers
        )
        self.assertEqual(receipt.status_code, 200)
        self.assertEqual(receipt.json()["tenant_id"], "tenant-a")
        self.assertEqual(receipt.json()["admitted_by_credential_id"], "test-full")
        self.assertEqual(first.headers["x-request-id"], "request-1")

    def test_payload_cannot_select_a_tenant(self) -> None:
        body = self.request_body()
        body["tenant_id"] = "tenant-b"

        response = self.client.post(
            "/v1/segments",
            json=body,
            headers={"authorization": f"Bearer {self.token}"},
        )

        self.assertEqual(response.status_code, 422)

    def test_gzip_segments_are_bounded_and_replay_across_encodings(self) -> None:
        headers = {"authorization": f"Bearer {self.token}"}
        identity = self.request_body()
        payload = base64.b64decode(identity["payload_base64"])
        compressed = gzip.compress(payload)

        def upload(wire, **overrides):
            body = {
                **identity,
                "compression": "gzip",
                "payload_base64": base64.b64encode(wire).decode("ascii"),
                **overrides,
            }
            return self.client.post("/v1/segments", json=body, headers=headers)

        for wire, overrides, code in (
            (compressed[:-1], {}, "invalid_compressed_payload"),
            (compressed + compressed, {}, "invalid_compressed_payload"),
            (compressed + b"x", {}, "invalid_compressed_payload"),
            (b"not gzip", {}, "invalid_compressed_payload"),
            (gzip.compress(b"x" * 1024 * 1024), {}, "expanded_size_mismatch"),
            (compressed, {"payload_sha256": "a" * 64}, "payload_digest_mismatch"),
        ):
            with self.subTest(code=code, size=len(wire)):
                rejected = upload(wire, **overrides)
                self.assertEqual(rejected.status_code, 400)
                self.assertEqual(rejected.json()["code"], code)

        node_budget = {
            "agent_memory_bytes": 1048576,
            "max_agent_memory_bytes": 0,
            "spool_free_bytes": 10485760,
            "min_spool_free_bytes": 0,
            "max_spool_bytes": 1073741824,
        }
        malformed = upload(compressed, node_budget={**node_budget, "max_spool_bytes": -1})
        self.assertEqual(malformed.status_code, 422)
        first = upload(compressed, node_budget=node_budget)
        self.assertEqual(first.status_code, 201, first.text)
        self.assertFalse(first.json()["replayed"])
        replay = self.client.post("/v1/segments", json=identity, headers=headers)
        self.assertEqual(replay.status_code, 201, replay.text)
        self.assertTrue(replay.json()["replayed"])
        self.assertEqual(first.json()["receipt_id"], replay.json()["receipt_id"])
        self.assertEqual(first.json()["payload_sha256"], identity["payload_sha256"])
        self.assertEqual((self.object_root / first.json()["object_key"]).read_bytes(), payload)

    def test_machine_permissions_separate_ingestion_from_telemetry_reads(self) -> None:
        ingest_headers = {"authorization": f"Bearer {self.ingest_token}"}
        read_headers = {"authorization": f"Bearer {self.read_token}"}

        admitted = self.client.post(
            "/v1/segments", json=self.request_body(), headers=ingest_headers
        )
        ingest_read = self.client.get(
            "/v1/attempts", params={"cluster_id": "cluster-a"}, headers=ingest_headers
        )
        ingest_receipt = self.client.get(
            f"/v1/receipts/{admitted.json()['receipt_id']}", headers=ingest_headers
        )
        read_ingest = self.client.post(
            "/v1/segments", json=self.request_body(), headers=read_headers
        )
        readable = self.client.get(
            "/v1/attempts", params={"cluster_id": "cluster-a"}, headers=read_headers
        )

        self.assertEqual(admitted.status_code, 201)
        self.assertEqual(ingest_receipt.status_code, 200)
        self.assertEqual(ingest_read.status_code, 403)
        self.assertEqual(ingest_read.json()["detail"]["code"], "machine_auth_forbidden")
        self.assertEqual(read_ingest.status_code, 403)
        self.assertEqual(read_ingest.json()["detail"]["code"], "machine_auth_forbidden")
        self.assertEqual(readable.status_code, 200)
        self.assertEqual(len(readable.json()["items"]), 1)

    def test_security_admin_revokes_a_tenant_credential_without_restart(self) -> None:
        security_headers = {"authorization": f"Bearer {self.security_token}"}
        retention_headers = {"authorization": f"Bearer {self.retention_token}"}
        ingest_headers = {"authorization": f"Bearer {self.ingest_token}"}
        path = "/v1/machine-credentials/test-ingest/revocation"

        admitted = self.client.post(
            "/v1/segments", json=self.request_body(), headers=ingest_headers
        )
        forbidden = self.client.post(
            path,
            json={"reason": "credential exposed"},
            headers=retention_headers,
        )
        cross_tenant = self.client.post(
            "/v1/machine-credentials/other-tenant-agent/revocation",
            json={"reason": "credential exposed"},
            headers=security_headers,
        )
        self_revoke = self.client.post(
            "/v1/machine-credentials/test-security/revocation",
            json={"reason": "rotate administrator"},
            headers=security_headers,
        )
        revoked = self.client.post(
            path,
            json={"reason": "credential exposed"},
            headers=security_headers,
        )
        replayed = self.client.post(
            path,
            json={"reason": "credential exposed"},
            headers=security_headers,
        )
        conflicting = self.client.post(
            path,
            json={"reason": "different incident"},
            headers=security_headers,
        )
        rejected = self.client.post(
            "/v1/segments", json=self.request_body(), headers=ingest_headers
        )
        history = self.client.get(
            "/v1/machine-credential-revocations", headers=security_headers
        )

        self.assertEqual(admitted.status_code, 201)
        self.assertEqual(forbidden.status_code, 403)
        self.assertEqual(cross_tenant.status_code, 404)
        self.assertEqual(self_revoke.status_code, 409)
        self.assertEqual(revoked.status_code, 201)
        self.assertEqual(revoked.json()["tenant_id"], "tenant-a")
        self.assertEqual(revoked.json()["credential_id"], "test-ingest")
        self.assertEqual(revoked.json()["reason"], "credential exposed")
        self.assertEqual(
            revoked.json()["revoked_by_credential_id"], "test-security"
        )
        self.assertEqual(replayed.status_code, 201)
        self.assertEqual(replayed.json()["revoked_at"], revoked.json()["revoked_at"])
        self.assertEqual(conflicting.status_code, 409)
        self.assertEqual(rejected.status_code, 401)
        self.assertEqual(rejected.json()["detail"]["code"], "machine_auth_invalid")
        self.assertEqual(history.status_code, 200)
        self.assertEqual(history.json(), [revoked.json()])

    def test_segment_endpoint_requires_json_and_a_bounded_body(self) -> None:
        headers = {"authorization": f"Bearer {self.token}"}
        wrong_type = self.client.post("/v1/segments", content=b"x", headers=headers)

        self.assertEqual(wrong_type.status_code, 415)
        self.assertEqual(wrong_type.json()["code"], "unsupported_content_type")

    def test_retention_admin_can_place_list_and_release_scoped_holds(self) -> None:
        ingest_headers = {"authorization": f"Bearer {self.ingest_token}"}
        read_headers = {"authorization": f"Bearer {self.read_token}"}
        admin_headers = {"authorization": f"Bearer {self.retention_token}"}
        self.assertEqual(
            self.client.post(
                "/v1/segments", json=self.request_body(), headers=ingest_headers
            ).status_code,
            201,
        )
        hold_id = "00000000-0000-0000-0000-000000000101"
        path = "/v1/attempts/attempt-1/retention-holds"

        forbidden = self.client.post(
            path,
            params={"cluster_id": "cluster-a"},
            json={"hold_id": hold_id, "reason": "customer legal request"},
            headers=read_headers,
        )
        placed = self.client.post(
            path,
            params={"cluster_id": "cluster-a"},
            json={"hold_id": hold_id, "reason": "customer legal request"},
            headers=admin_headers,
        )
        replayed = self.client.post(
            path,
            params={"cluster_id": "cluster-a"},
            json={"hold_id": hold_id, "reason": "customer legal request"},
            headers=admin_headers,
        )
        listed = self.client.get(
            path,
            params={"cluster_id": "cluster-a", "state": "active"},
            headers=admin_headers,
        )

        self.assertEqual(forbidden.status_code, 403)
        self.assertEqual(placed.status_code, 201)
        self.assertEqual(replayed.status_code, 201)
        self.assertEqual(placed.json()["placed_by_credential_id"], "test-retention")
        self.assertEqual(placed.json()["reason"], "customer legal request")
        self.assertEqual(len(listed.json()), 1)

        wrong_attempt = self.client.delete(
            f"/v1/attempts/different-attempt/retention-holds/{hold_id}",
            params={"cluster_id": "cluster-a"},
            headers=admin_headers,
        )
        released = self.client.delete(
            f"{path}/{hold_id}",
            params={"cluster_id": "cluster-a"},
            headers=admin_headers,
        )
        released_again = self.client.delete(
            f"{path}/{hold_id}",
            params={"cluster_id": "cluster-a"},
            headers=admin_headers,
        )
        released_list = self.client.get(
            path,
            params={"cluster_id": "cluster-a", "state": "released"},
            headers=admin_headers,
        )

        self.assertEqual(wrong_attempt.status_code, 404)
        self.assertEqual(released.status_code, 200)
        self.assertEqual(released.json()["state"], "released")
        self.assertEqual(released.json()["released_by_credential_id"], "test-retention")
        self.assertEqual(released_again.status_code, 200)
        self.assertEqual(len(released_list.json()), 1)

    def test_retention_admin_versions_cluster_policy_for_new_attempts(self) -> None:
        ingest_headers = {"authorization": f"Bearer {self.ingest_token}"}
        read_headers = {"authorization": f"Bearer {self.read_token}"}
        admin_headers = {"authorization": f"Bearer {self.retention_token}"}
        policy_path = "/v1/retention-policies/cluster-a"

        forbidden = self.client.put(
            policy_path,
            json={"retention_seconds": 3600},
            headers=read_headers,
        )
        invalid = self.client.put(
            policy_path,
            json={"retention_seconds": 300},
            headers=admin_headers,
        )
        first_policy = self.client.put(
            policy_path,
            json={"retention_seconds": 3600},
            headers=admin_headers,
        )
        first_body = self.request_body()
        first_body.update(
            {
                "attempt_id": "attempt-policy-api-one",
                "producer_id": "node-agent-policy-api-one",
            }
        )
        first_admission = self.client.post(
            "/v1/segments", json=first_body, headers=ingest_headers
        )

        second_policy = self.client.put(
            policy_path,
            json={"retention_seconds": 7200},
            headers=admin_headers,
        )
        second_body = self.request_body()
        second_body.update(
            {
                "attempt_id": "attempt-policy-api-two",
                "producer_id": "node-agent-policy-api-two",
            }
        )
        second_admission = self.client.post(
            "/v1/segments", json=second_body, headers=ingest_headers
        )
        history = self.client.get(policy_path, headers=admin_headers)
        hidden = self.client.get(policy_path, headers=read_headers)
        wrong_cluster = self.client.put(
            "/v1/retention-policies/cluster-b",
            json={"retention_seconds": 3600},
            headers=admin_headers,
        )
        first_attempt = self.client.get(
            "/v1/attempts/attempt-policy-api-one",
            params={"cluster_id": "cluster-a"},
            headers=read_headers,
        )
        second_attempt = self.client.get(
            "/v1/attempts/attempt-policy-api-two",
            params={"cluster_id": "cluster-a"},
            headers=read_headers,
        )

        self.assertEqual(forbidden.status_code, 403)
        self.assertEqual(invalid.status_code, 422)
        self.assertEqual(first_policy.status_code, 201)
        self.assertEqual(first_policy.json()["version"], 1)
        self.assertTrue(first_policy.json()["automatic_expiry_enabled"])
        self.assertEqual(first_admission.status_code, 201)
        self.assertEqual(second_policy.status_code, 201)
        self.assertEqual(second_policy.json()["version"], 2)
        self.assertEqual(second_admission.status_code, 201)
        self.assertEqual([item["version"] for item in history.json()], [2, 1])
        self.assertEqual(
            {item["created_by_credential_id"] for item in history.json()},
            {"test-retention"},
        )
        self.assertEqual(hidden.status_code, 403)
        self.assertEqual(wrong_cluster.status_code, 404)
        self.assertEqual(first_attempt.json()["retention_policy_version"], 1)
        self.assertIsNotNone(first_attempt.json()["retention_expires_at"])
        self.assertEqual(second_attempt.json()["retention_policy_version"], 2)
        self.assertIsNotNone(second_attempt.json()["retention_expires_at"])

    def test_retention_admin_previews_and_confirms_legacy_attempt_backfill(self) -> None:
        ingest_headers = {"authorization": f"Bearer {self.ingest_token}"}
        read_headers = {"authorization": f"Bearer {self.read_token}"}
        admin_headers = {"authorization": f"Bearer {self.retention_token}"}
        for attempt_id in ("legacy-api-one", "legacy-api-two"):
            body = self.request_body()
            body.update(
                {"attempt_id": attempt_id, "producer_id": f"node-{attempt_id}"}
            )
            self.assertEqual(
                self.client.post(
                    "/v1/segments", json=body, headers=ingest_headers
                ).status_code,
                201,
            )
        policy = self.client.put(
            "/v1/retention-policies/cluster-a",
            json={"retention_seconds": 3600},
            headers=admin_headers,
        )
        self.assertEqual(policy.status_code, 201)
        path = "/v1/retention-policies/cluster-a/backfills"

        forbidden = self.client.post(
            path,
            json={"policy_version": 1},
            headers=read_headers,
        )
        missing_confirmation = self.client.post(
            path,
            json={"policy_version": 1, "apply": True},
            headers=admin_headers,
        )
        preview = self.client.post(
            path,
            json={"policy_version": 1, "max_attempts": 10},
            headers=admin_headers,
        )
        stale = self.client.post(
            path,
            json={
                "policy_version": 1,
                "max_attempts": 10,
                "apply": True,
                "expected_eligible_attempts": 1,
                "expected_due_attempts": 0,
                "expected_candidate_digest": preview.json()["candidate_digest"],
            },
            headers=admin_headers,
        )
        applied = self.client.post(
            path,
            json={
                "policy_version": 1,
                "max_attempts": 10,
                "apply": True,
                "expected_eligible_attempts": preview.json()["eligible_attempts"],
                "expected_due_attempts": preview.json()["due_attempts"],
                "expected_candidate_digest": preview.json()["candidate_digest"],
            },
            headers=admin_headers,
        )
        repeated_preview = self.client.post(
            path,
            json={"policy_version": 1, "max_attempts": 10},
            headers=admin_headers,
        )
        wrong_cluster = self.client.post(
            "/v1/retention-policies/cluster-b/backfills",
            json={"policy_version": 1},
            headers=admin_headers,
        )
        replacement = self.client.put(
            "/v1/retention-policies/cluster-a",
            json={"retention_seconds": 7200},
            headers=admin_headers,
        )
        migration_without_reason = self.client.post(
            path,
            json={"policy_version": 2, "source_policy_version": 1},
            headers=admin_headers,
        )
        migration_preview = self.client.post(
            path,
            json={
                "policy_version": 2,
                "source_policy_version": 1,
                "reason": "extend investigation window",
                "max_attempts": 10,
            },
            headers=admin_headers,
        )
        migration_applied = self.client.post(
            path,
            json={
                "policy_version": 2,
                "source_policy_version": 1,
                "reason": "extend investigation window",
                "max_attempts": 10,
                "apply": True,
                "expected_eligible_attempts": migration_preview.json()[
                    "eligible_attempts"
                ],
                "expected_due_attempts": migration_preview.json()["due_attempts"],
                "expected_candidate_digest": migration_preview.json()[
                    "candidate_digest"
                ],
            },
            headers=admin_headers,
        )

        self.assertEqual(forbidden.status_code, 403)
        self.assertEqual(missing_confirmation.status_code, 422)
        self.assertEqual(preview.status_code, 200)
        self.assertEqual(preview.json()["mode"], "preview")
        self.assertEqual(preview.json()["eligible_attempts"], 2)
        self.assertEqual(preview.json()["updated_attempts"], 0)
        self.assertEqual(stale.status_code, 409)
        self.assertEqual(applied.status_code, 200)
        self.assertEqual(applied.json()["mode"], "applied")
        self.assertEqual(applied.json()["updated_attempts"], 2)
        self.assertEqual(
            applied.json()["requested_by_credential_id"], "test-retention"
        )
        self.assertIsNotNone(applied.json()["backfill_id"])
        self.assertEqual(repeated_preview.json()["eligible_attempts"], 0)
        self.assertEqual(wrong_cluster.status_code, 404)
        self.assertEqual(replacement.status_code, 201)
        self.assertEqual(migration_without_reason.status_code, 422)
        self.assertEqual(migration_preview.status_code, 200)
        self.assertEqual(migration_preview.json()["source_policy_version"], 1)
        self.assertEqual(migration_preview.json()["eligible_attempts"], 2)
        self.assertEqual(migration_applied.status_code, 200)
        self.assertEqual(migration_applied.json()["policy_version"], 2)
        self.assertEqual(
            migration_applied.json()["reason"], "extend investigation window"
        )
        self.assertEqual(migration_applied.json()["updated_attempts"], 2)
        for attempt_id in ("legacy-api-one", "legacy-api-two"):
            detail = self.client.get(
                f"/v1/attempts/{attempt_id}",
                params={"cluster_id": "cluster-a"},
                headers=read_headers,
            )
            self.assertEqual(detail.json()["retention_policy_version"], 2)
            self.assertIsNotNone(detail.json()["retention_expires_at"])

    def test_retention_admin_schedules_future_policy_activation(self) -> None:
        ingest_headers = {"authorization": f"Bearer {self.ingest_token}"}
        admin_headers = {"authorization": f"Bearer {self.retention_token}"}
        path = "/v1/retention-policies/cluster-a"
        first = self.client.put(
            path,
            json={"retention_seconds": 3600},
            headers=admin_headers,
        )
        scheduled_at = datetime.now(timezone.utc) + timedelta(days=1)
        scheduled = self.client.put(
            path,
            json={
                "retention_seconds": 7200,
                "effective_at": scheduled_at.isoformat(),
            },
            headers=admin_headers,
        )
        too_distant = self.client.put(
            path,
            json={
                "retention_seconds": 10800,
                "effective_at": (
                    datetime.now(timezone.utc) + timedelta(days=367)
                ).isoformat(),
            },
            headers=admin_headers,
        )
        body = self.request_body()
        body.update(
            {
                "attempt_id": "attempt-before-scheduled-policy",
                "producer_id": "node-before-scheduled-policy",
            }
        )
        admission = self.client.post(
            "/v1/segments", json=body, headers=ingest_headers
        )
        history = self.client.get(path, headers=admin_headers)
        premature_backfill = self.client.post(
            f"{path}/backfills",
            json={"policy_version": 2},
            headers=admin_headers,
        )

        self.assertEqual(first.status_code, 201)
        self.assertEqual(first.json()["activation_status"], "active")
        self.assertEqual(scheduled.status_code, 201)
        self.assertEqual(scheduled.json()["version"], 2)
        self.assertEqual(scheduled.json()["activation_status"], "scheduled")
        self.assertEqual(too_distant.status_code, 422)
        self.assertEqual(admission.status_code, 201)
        self.assertEqual(
            [item["activation_status"] for item in history.json()],
            ["scheduled", "active"],
        )
        self.assertEqual(premature_backfill.status_code, 409)
        detail = self.client.get(
            "/v1/attempts/attempt-before-scheduled-policy",
            params={"cluster_id": "cluster-a"},
            headers={"authorization": f"Bearer {self.read_token}"},
        )
        self.assertEqual(detail.json()["retention_policy_version"], 1)

    def test_retention_admin_applies_case_policy_over_cluster_default(self) -> None:
        ingest_headers = {"authorization": f"Bearer {self.ingest_token}"}
        read_headers = {"authorization": f"Bearer {self.read_token}"}
        admin_headers = {"authorization": f"Bearer {self.retention_token}"}
        path = "/v1/retention-policies/cluster-a"
        cluster_policy = self.client.put(
            path,
            json={"retention_seconds": 3600},
            headers=admin_headers,
        )
        case_policy = self.client.put(
            path,
            json={"retention_seconds": 7200, "logical_case_id": "case-a"},
            headers=admin_headers,
        )
        for attempt_id, logical_case_id in {
            "attempt-case-policy-a": "case-a",
            "attempt-case-policy-b": "case-b",
        }.items():
            body = self.request_body()
            body.update(
                {
                    "attempt_id": attempt_id,
                    "producer_id": f"node-{attempt_id}",
                    "logical_case_id": logical_case_id,
                }
            )
            self.assertEqual(
                self.client.post(
                    "/v1/segments", json=body, headers=ingest_headers
                ).status_code,
                201,
            )
        history = self.client.get(path, headers=admin_headers)

        self.assertEqual(cluster_policy.status_code, 201)
        self.assertIsNone(cluster_policy.json()["logical_case_id"])
        self.assertEqual(cluster_policy.json()["activation_status"], "active")
        self.assertEqual(case_policy.status_code, 201)
        self.assertEqual(case_policy.json()["logical_case_id"], "case-a")
        self.assertEqual(case_policy.json()["activation_status"], "active")
        self.assertEqual(
            [item["logical_case_id"] for item in history.json()],
            ["case-a", None],
        )
        self.assertEqual(
            [item["activation_status"] for item in history.json()],
            ["active", "active"],
        )
        case_a = self.client.get(
            "/v1/attempts/attempt-case-policy-a",
            params={"cluster_id": "cluster-a"},
            headers=read_headers,
        )
        case_b = self.client.get(
            "/v1/attempts/attempt-case-policy-b",
            params={"cluster_id": "cluster-a"},
            headers=read_headers,
        )
        self.assertEqual(case_a.json()["retention_policy_version"], 2)
        self.assertEqual(case_b.json()["retention_policy_version"], 1)

    def test_retention_admin_cancels_only_scheduled_policy_revisions(self) -> None:
        read_headers = {"authorization": f"Bearer {self.read_token}"}
        admin_headers = {"authorization": f"Bearer {self.retention_token}"}
        path = "/v1/retention-policies/cluster-a"
        active = self.client.put(
            path,
            json={"retention_seconds": 3600},
            headers=admin_headers,
        )
        scheduled = self.client.put(
            path,
            json={
                "retention_seconds": 7200,
                "effective_at": (
                    datetime.now(timezone.utc) + timedelta(days=1)
                ).isoformat(),
            },
            headers=admin_headers,
        )
        cancellation_path = f"{path}/2/cancellation"
        forbidden = self.client.post(
            cancellation_path,
            json={"reason": "operator correction"},
            headers=read_headers,
        )
        cancelled = self.client.post(
            cancellation_path,
            json={"reason": "operator correction"},
            headers=admin_headers,
        )
        replayed = self.client.post(
            cancellation_path,
            json={"reason": "operator correction"},
            headers=admin_headers,
        )
        conflicting = self.client.post(
            cancellation_path,
            json={"reason": "different correction"},
            headers=admin_headers,
        )
        active_cancellation = self.client.post(
            f"{path}/1/cancellation",
            json={"reason": "cannot cancel active policy"},
            headers=admin_headers,
        )
        cancelled_backfill = self.client.post(
            f"{path}/backfills",
            json={"policy_version": 2},
            headers=admin_headers,
        )
        history = self.client.get(path, headers=admin_headers)

        self.assertEqual(active.status_code, 201)
        self.assertEqual(scheduled.status_code, 201)
        self.assertEqual(forbidden.status_code, 403)
        self.assertEqual(cancelled.status_code, 200)
        self.assertEqual(cancelled.json()["activation_status"], "cancelled")
        self.assertEqual(cancelled.json()["cancellation_reason"], "operator correction")
        self.assertEqual(
            cancelled.json()["cancelled_by_credential_id"], "test-retention"
        )
        self.assertIsNotNone(cancelled.json()["cancelled_at"])
        self.assertEqual(replayed.status_code, 200)
        self.assertEqual(replayed.json()["cancelled_at"], cancelled.json()["cancelled_at"])
        self.assertEqual(conflicting.status_code, 409)
        self.assertEqual(active_cancellation.status_code, 409)
        self.assertEqual(cancelled_backfill.status_code, 409)
        self.assertEqual(
            [item["activation_status"] for item in history.json()],
            ["cancelled", "active"],
        )

    def test_attempt_catalog_is_cluster_scoped_and_stably_paginated(self) -> None:
        headers = {"authorization": f"Bearer {self.token}"}
        first_body = self.request_body()
        first_body.update(
            {
                "attempt_id": "attempt-a",
                "workflow_execution_id": "workflow-1",
                "logical_case_id": "case-a",
                "scheduler_source_identity": "slurm:cluster-a:derived:a",
            }
        )
        second_body = self.request_body()
        second_body.update({"attempt_id": "attempt-b", "producer_id": "node-agent-2"})
        self.assertEqual(
            self.client.post("/v1/segments", json=first_body, headers=headers).status_code,
            201,
        )
        self.assertEqual(
            self.client.post("/v1/segments", json=second_body, headers=headers).status_code,
            201,
        )

        first_page = self.client.get(
            "/v1/attempts", params={"cluster_id": "cluster-a", "limit": 1}, headers=headers
        )
        self.assertEqual(first_page.status_code, 200)
        self.assertEqual([item["attempt_id"] for item in first_page.json()["items"]], ["attempt-a"])
        self.assertEqual(first_page.json()["next_cursor"], "attempt-a")
        second_page = self.client.get(
            "/v1/attempts",
            params={
                "cluster_id": "cluster-a",
                "limit": 1,
                "cursor": first_page.json()["next_cursor"],
            },
            headers=headers,
        )
        self.assertEqual([item["attempt_id"] for item in second_page.json()["items"]], ["attempt-b"])
        self.assertIsNone(second_page.json()["next_cursor"])

        detail = self.client.get(
            "/v1/attempts/attempt-a", params={"cluster_id": "cluster-a"}, headers=headers
        )
        denied = self.client.get(
            "/v1/attempts/attempt-a", params={"cluster_id": "cluster-b"}, headers=headers
        )
        self.assertEqual(detail.status_code, 200)
        self.assertEqual(detail.json()["workflow_execution_id"], "workflow-1")
        self.assertEqual(detail.json()["scheduler_state"], "unknown")
        self.assertEqual(detail.json()["telemetry_status"], "available")
        self.assertEqual(detail.json()["retention_status"], "none")
        self.assertEqual(detail.json()["active_retention_holds"], 0)
        self.assertIsNone(detail.json()["retention_expires_at"])
        self.assertEqual(detail.json()["segment_count"], 1)
        self.assertEqual(denied.status_code, 404)

        retention_deadline = datetime(2026, 10, 4, 12, 0, tzinfo=timezone.utc)
        engine = build_engine(self.database_url)
        sessions = build_session_factory(engine)
        with sessions.begin() as session:
            record = session.get(AttemptRecord, ("tenant-a", "cluster-a", "attempt-a"))
            self.assertIsNotNone(record)
            record.retention_expires_at = retention_deadline
        engine.dispose()

        retained = self.client.get(
            "/v1/attempts/attempt-a", params={"cluster_id": "cluster-a"}, headers=headers
        )
        self.assertEqual(retained.status_code, 200)
        self.assertTrue(
            retained.json()["retention_expires_at"].startswith("2026-10-04T12:00:00")
        )

        self.app.state.ingestion.place_attempt_hold(
            "tenant-a",
            "cluster-a",
            "attempt-a",
            "00000000-0000-0000-0000-000000000071",
            "legal review details must not be exposed",
        )
        held = self.client.get(
            "/v1/attempts/attempt-a", params={"cluster_id": "cluster-a"}, headers=headers
        )
        self.assertEqual(held.status_code, 200)
        self.assertEqual(held.json()["retention_status"], "held")
        self.assertEqual(held.json()["active_retention_holds"], 1)
        self.assertNotIn("legal review details", held.text)

    def test_production_schema_check_requires_migration_marker(self) -> None:
        engine = build_engine("sqlite:///:memory:")
        initialize_schema(engine)
        with self.assertRaisesRegex(RuntimeError, "alembic_version"):
            assert_schema_ready(engine)
        engine.dispose()

    def test_scheduler_observations_are_cluster_scoped(self) -> None:
        engine = build_engine(self.database_url)
        sessions = build_session_factory(engine)
        observed = datetime(2026, 9, 16, 12, 0, tzinfo=timezone.utc)
        with sessions() as session:
            session.add(
                SchedulerObservation(
                    observation_id="observation-1",
                    tenant_id="tenant-a",
                    cluster_id="cluster-a",
                    adapter="slurm",
                    adapter_version="slurm-sacct-json-v1",
                    source_identity="slurm:cluster-a:derived:abc",
                    job_id="44",
                    array_job_id=None,
                    array_task_id=None,
                    step_id=None,
                    restart_count=0,
                    state="running",
                    state_reason=None,
                    submitted_at=observed,
                    started_at=observed,
                    ended_at=None,
                    allocated_nodes=2,
                    allocated_cpus=64,
                    account="science",
                    partition="compute",
                    user_ref="opaque-user-ref",
                    observed_at=observed,
                    raw_json='{"job_id":"44"}',
                    first_seen_at=observed,
                )
            )
            session.commit()
        engine.dispose()

        headers = {"authorization": f"Bearer {self.token}"}
        allowed = self.client.get(
            "/v1/scheduler/observations?cluster_id=cluster-a&job_id=44",
            headers=headers,
        )
        denied = self.client.get(
            "/v1/scheduler/observations?cluster_id=cluster-b",
            headers=headers,
        )
        allocation = self.client.get(
            "/v1/scheduler/allocation",
            params={
                "cluster_id": "cluster-a",
                "source_identity": "slurm:cluster-a:derived:abc",
            },
            headers=headers,
        )

        self.assertEqual(allowed.status_code, 200)
        self.assertEqual(allowed.json()[0]["job_id"], "44")
        self.assertEqual(allowed.json()[0]["state"], "running")
        self.assertEqual(allowed.json()[0]["allocated_cpus"], 64)
        self.assertEqual(denied.status_code, 404)
        self.assertEqual(allocation.status_code, 200)
        self.assertEqual(allocation.json()["coverage_status"], "observed")
        self.assertEqual(allocation.json()["intervals"][0]["allocated_nodes"], 2)
        self.assertIn("attempt_not_terminal", allocation.json()["coverage_reasons"])

    def test_report_metadata_is_current_generation_and_cluster_scoped(self) -> None:
        engine = build_engine(self.database_url)
        sessions = build_session_factory(engine)
        now = datetime(2026, 9, 19, 12, 0, tzinfo=timezone.utc)
        with sessions.begin() as session:
            session.add(
                AttemptGeneration(
                    tenant_id="tenant-a",
                    cluster_id="cluster-a",
                    attempt_id="attempt-report",
                    generation=0,
                    deleted_at=None,
                )
            )
            session.add(
                ReportRevision(
                    revision_id="revision-1",
                    tenant_id="tenant-a",
                    cluster_id="cluster-a",
                    attempt_id="attempt-report",
                    deletion_generation=0,
                    revision_number=1,
                    input_fingerprint="1" * 64,
                    segment_count=2,
                    record_count=8,
                    report_object_key="internal/object.json",
                    report_sha256="2" * 64,
                    parquet_object_key="internal/records.parquet",
                    parquet_sha256="3" * 64,
                    parquet_schema_version="normalized-record-v2",
                    parquet_row_count=8,
                    builder_version="attempt-manifest-v1",
                    created_at=now,
                )
            )
            session.add(
                ReportHead(
                    tenant_id="tenant-a",
                    cluster_id="cluster-a",
                    attempt_id="attempt-report",
                    deletion_generation=0,
                    revision_number=1,
                    revision_id="revision-1",
                    input_fingerprint="1" * 64,
                    updated_at=now,
                )
            )
        engine.dispose()
        headers = {"authorization": f"Bearer {self.token}"}

        allowed = self.client.get(
            "/v1/reports/attempt-report",
            params={"cluster_id": "cluster-a"},
            headers=headers,
        )
        denied = self.client.get(
            "/v1/reports/attempt-report",
            params={"cluster_id": "cluster-b"},
            headers=headers,
        )

        self.assertEqual(allowed.status_code, 200)
        self.assertEqual(allowed.json()["revision_number"], 1)
        self.assertEqual(allowed.json()["record_count"], 8)
        self.assertTrue(allowed.json()["current"])
        self.assertFalse(allowed.json()["download_available"])
        self.assertTrue(allowed.json()["parquet_available"])
        self.assertEqual(allowed.json()["parquet_schema_version"], "normalized-record-v2")
        self.assertEqual(allowed.json()["parquet_row_count"], 8)
        self.assertNotIn("report_object_key", allowed.json())
        self.assertNotIn("parquet_object_key", allowed.json())
        self.assertEqual(denied.status_code, 404)

        engine = build_engine(self.database_url)
        sessions = build_session_factory(engine)
        with sessions.begin() as session:
            generation = session.get(
                AttemptGeneration, ("tenant-a", "cluster-a", "attempt-report")
            )
            assert generation is not None
            generation.generation = 1
            generation.deleted_at = now
        engine.dispose()
        deleted = self.client.get(
            "/v1/reports/attempt-report",
            params={"cluster_id": "cluster-a"},
            headers=headers,
        )
        self.assertEqual(deleted.status_code, 404)

    def test_report_artifacts_require_dedicated_scope_and_are_audited(self) -> None:
        report_payload = b'{"coverage_status":"complete","attempt_id":"attempt-download"}\n'
        parquet_payload = b"PAR1-bounded-test-artifact"
        report_digest = hashlib.sha256(report_payload).hexdigest()
        parquet_digest = hashlib.sha256(parquet_payload).hexdigest()
        report_key = "reports/test/download.json"
        parquet_key = "reports/test/download.parquet"
        store = LocalObjectStore(self.object_root)
        store.put_verified(report_key, report_payload, report_digest)
        store.put_verified(parquet_key, parquet_payload, parquet_digest)
        now = datetime(2026, 10, 23, 12, 0, tzinfo=timezone.utc)
        engine = build_engine(self.database_url)
        sessions = build_session_factory(engine)
        with sessions.begin() as session:
            session.add(AttemptGeneration(
                tenant_id="tenant-a", cluster_id="cluster-a",
                attempt_id="attempt-download", generation=0, deleted_at=None,
            ))
            session.add(ReportRevision(
                revision_id="revision-download", tenant_id="tenant-a",
                cluster_id="cluster-a", attempt_id="attempt-download",
                deletion_generation=0, revision_number=1,
                input_fingerprint="6" * 64, segment_count=1, record_count=1,
                report_object_key=report_key, report_sha256=report_digest,
                parquet_object_key=parquet_key, parquet_sha256=parquet_digest,
                parquet_schema_version="normalized-record-v2", parquet_row_count=1,
                builder_version="attempt-manifest-v1", created_at=now,
            ))
            session.add(ReportHead(
                tenant_id="tenant-a", cluster_id="cluster-a",
                attempt_id="attempt-download", deletion_generation=0,
                revision_number=1, revision_id="revision-download",
                input_fingerprint="6" * 64, updated_at=now,
            ))
        engine.dispose()

        read_headers = {"Authorization": f"Bearer {self.read_token}"}
        evidence_headers = {"Authorization": f"Bearer {self.evidence_token}"}
        approval_headers = {"Authorization": f"Bearer {self.evidence_approval_token}"}
        approval_forbidden = self.client.post(
            "/v1/reports/attempt-download/export-grants",
            params={"cluster_id": "cluster-a"}, headers=evidence_headers,
            json={"artifact_kind": "report", "expires_in_seconds": 600,
                  "reason": "download for incident analysis"},
        )
        approval_isolated = self.client.post(
            "/v1/reports/attempt-download/export-grants",
            params={"cluster_id": "cluster-a"},
            headers={"Authorization": f"Bearer {self.other_evidence_approval_token}"},
            json={"artifact_kind": "report", "expires_in_seconds": 600,
                  "reason": "cross-tenant attempt"},
        )
        report_grant = self.client.post(
            "/v1/reports/attempt-download/export-grants",
            params={"cluster_id": "cluster-a"}, headers=approval_headers,
            json={"artifact_kind": "report", "expires_in_seconds": 600,
                  "reason": "download for incident analysis"},
        )
        parquet_grant = self.client.post(
            "/v1/reports/attempt-download/export-grants",
            params={"cluster_id": "cluster-a"}, headers=approval_headers,
            json={"artifact_kind": "parquet", "expires_in_seconds": 600,
                  "reason": "bounded offline rank analysis"},
        )
        self.assertEqual(approval_forbidden.status_code, 403)
        self.assertEqual(approval_isolated.status_code, 404)
        self.assertEqual(report_grant.status_code, 201)
        self.assertEqual(report_grant.json()["state"], "active")
        self.assertEqual(parquet_grant.status_code, 201)
        forbidden = self.client.get(
            "/v1/reports/attempt-download/artifact",
            params={"cluster_id": "cluster-a", "grant_id": report_grant.json()["grant_id"]},
            headers=read_headers,
        )
        isolated = self.client.get(
            "/v1/reports/attempt-download/artifact",
            params={"cluster_id": "cluster-a", "grant_id": report_grant.json()["grant_id"]},
            headers={"Authorization": f"Bearer {self.other_evidence_token}"},
        )
        metadata = self.client.get(
            "/v1/reports/attempt-download",
            params={"cluster_id": "cluster-a"},
            headers=evidence_headers,
        )
        with ThreadPoolExecutor(max_workers=1) as pool:
            pending = pool.submit(
                self.client.get, "/v1/reports/attempt-download/artifact",
                params={"cluster_id": "cluster-a", "grant_id": report_grant.json()["grant_id"]},
                headers=evidence_headers,
            )
            try:
                self.assertTrue(self.download_sending.wait(5))
                busy = self.client.get(
                    "/v1/reports/attempt-download/artifact",
                    params={"cluster_id": "cluster-a", "grant_id": parquet_grant.json()["grant_id"]},
                    headers=evidence_headers,
                )
                self.assertEqual(busy.status_code, 429)
                self.assertEqual(busy.headers["retry-after"], "1")
                self.assertEqual(busy.json()["detail"]["code"], "evidence_download_capacity_exhausted")
                self.assertEqual(self.client.get("/healthz").status_code, 200)
            finally:
                self.release_download.set()
            report = pending.result(timeout=5)
        replay = self.client.get(
            "/v1/reports/attempt-download/artifact",
            params={"cluster_id": "cluster-a", "grant_id": report_grant.json()["grant_id"]},
            headers=evidence_headers,
        )
        parquet = self.client.get(
            "/v1/reports/attempt-download/artifact",
            params={"cluster_id": "cluster-a", "grant_id": parquet_grant.json()["grant_id"]},
            headers=evidence_headers,
        )

        self.assertEqual(forbidden.status_code, 403)
        self.assertEqual(isolated.status_code, 404)
        self.assertEqual(metadata.status_code, 200)
        self.assertTrue(metadata.json()["download_available"])
        self.assertEqual(report.status_code, 200)
        self.assertEqual(report.content, report_payload)
        self.assertEqual(report.headers["content-type"], "application/json")
        self.assertEqual(report.headers["cache-control"], "no-store")
        self.assertEqual(report.headers["x-content-sha256"], report_digest)
        self.assertIn("ranklens-attempt-download-r1.json", report.headers["content-disposition"])
        self.assertEqual(replay.status_code, 409)
        self.assertEqual(replay.json()["detail"]["code"], "evidence_export_grant_consumed")
        self.assertEqual(parquet.status_code, 200)
        self.assertEqual(parquet.content, parquet_payload)
        self.assertEqual(parquet.headers["content-type"], "application/vnd.apache.parquet")
        grant_history = self.client.get(
            "/v1/evidence-export-grants",
            params={"cluster_id": "cluster-a", "attempt_id": "attempt-download"},
            headers=approval_headers,
        )
        self.assertEqual(grant_history.status_code, 200)
        self.assertEqual(len(grant_history.json()), 2)
        self.assertEqual({item["state"] for item in grant_history.json()}, {"consumed"})
        dual_headers = {"Authorization": f"Bearer {self.dual_evidence_token}"}
        self_approved_grant = self.client.post(
            "/v1/reports/attempt-download/export-grants",
            params={"cluster_id": "cluster-a"},
            headers=dual_headers,
            json={"artifact_kind": "report", "expires_in_seconds": 600,
                  "reason": "verify separation of approval and download"},
        )
        self.assertEqual(self_approved_grant.status_code, 201)
        self_approved_download = self.client.get(
            "/v1/reports/attempt-download/artifact",
            params={
                "cluster_id": "cluster-a",
                "grant_id": self_approved_grant.json()["grant_id"],
            },
            headers=dual_headers,
        )
        self.assertEqual(self_approved_download.status_code, 403)
        self.assertEqual(
            self_approved_download.json()["detail"]["code"],
            "evidence_export_self_approval_forbidden",
        )
        cancellation_grant = self.client.post(
            "/v1/reports/attempt-download/export-grants",
            params={"cluster_id": "cluster-a"},
            headers=approval_headers,
            json={"artifact_kind": "report", "expires_in_seconds": 600,
                  "reason": "temporary customer evidence request"},
        )
        self.assertEqual(cancellation_grant.status_code, 201)
        cancellation_path = (
            "/v1/evidence-export-grants/"
            f"{cancellation_grant.json()['grant_id']}/cancellation"
        )
        cancellation_forbidden = self.client.post(
            cancellation_path,
            params={"cluster_id": "cluster-a"},
            headers=evidence_headers,
            json={"reason": "request withdrawn"},
        )
        cancellation_isolated = self.client.post(
            cancellation_path,
            params={"cluster_id": "cluster-a"},
            headers={"Authorization": f"Bearer {self.other_evidence_approval_token}"},
            json={"reason": "cross-tenant cancellation"},
        )
        cancellation = self.client.post(
            cancellation_path,
            params={"cluster_id": "cluster-a"},
            headers=approval_headers,
            json={"reason": "request withdrawn"},
        )
        cancellation_replay = self.client.post(
            cancellation_path,
            params={"cluster_id": "cluster-a"},
            headers=approval_headers,
            json={"reason": "request withdrawn"},
        )
        cancellation_conflict = self.client.post(
            cancellation_path,
            params={"cluster_id": "cluster-a"},
            headers=approval_headers,
            json={"reason": "different cancellation reason"},
        )
        cancelled_download = self.client.get(
            "/v1/reports/attempt-download/artifact",
            params={
                "cluster_id": "cluster-a",
                "grant_id": cancellation_grant.json()["grant_id"],
            },
            headers=evidence_headers,
        )
        consumed_cancellation = self.client.post(
            f"/v1/evidence-export-grants/{report_grant.json()['grant_id']}/cancellation",
            params={"cluster_id": "cluster-a"},
            headers=approval_headers,
            json={"reason": "too late to revoke"},
        )
        self.assertEqual(cancellation_forbidden.status_code, 403)
        self.assertEqual(cancellation_isolated.status_code, 404)
        self.assertEqual(cancellation.status_code, 200)
        self.assertEqual(cancellation.json()["state"], "cancelled")
        self.assertEqual(
            cancellation.json()["cancelled_by_credential_id"],
            "test-evidence-approver",
        )
        self.assertEqual(cancellation.json()["cancellation_reason"], "request withdrawn")
        self.assertEqual(
            cancellation_replay.json()["cancelled_at"], cancellation.json()["cancelled_at"]
        )
        self.assertEqual(cancellation_conflict.status_code, 409)
        self.assertEqual(
            cancellation_conflict.json()["detail"]["code"],
            "evidence_export_grant_cancellation_conflict",
        )
        self.assertEqual(cancelled_download.status_code, 409)
        self.assertEqual(
            cancelled_download.json()["detail"]["code"],
            "evidence_export_grant_cancelled",
        )
        self.assertEqual(consumed_cancellation.status_code, 409)
        self.assertEqual(
            consumed_cancellation.json()["detail"]["code"],
            "evidence_export_grant_consumed",
        )
        audit_forbidden = self.client.get(
            "/v1/evidence-downloads",
            params={"cluster_id": "cluster-a"},
            headers=read_headers,
        )
        audit_history = self.client.get(
            "/v1/evidence-downloads",
            params={"cluster_id": "cluster-a", "attempt_id": "attempt-download"},
            headers=evidence_headers,
        )
        isolated_history = self.client.get(
            "/v1/evidence-downloads",
            params={"cluster_id": "cluster-a"},
            headers={"Authorization": f"Bearer {self.other_evidence_token}"},
        )
        self.assertEqual(audit_forbidden.status_code, 403)
        self.assertEqual(audit_history.status_code, 200)
        self.assertEqual(len(audit_history.json()), 2)
        self.assertEqual(
            {item["artifact_kind"] for item in audit_history.json()},
            {"report", "parquet"},
        )
        self.assertEqual(isolated_history.status_code, 200)
        self.assertEqual(isolated_history.json(), [])

        engine = build_engine(self.database_url)
        sessions = build_session_factory(engine)
        with sessions() as session:
            report_audit = session.get(
                EvidenceDownloadAudit, report.headers["x-ranklens-download-id"]
            )
            parquet_audit = session.get(
                EvidenceDownloadAudit, parquet.headers["x-ranklens-download-id"]
            )
            assert report_audit is not None
            assert parquet_audit is not None
            self.assertEqual(report_audit.downloaded_by_credential_id, "test-evidence")
            self.assertEqual(report_audit.payload_bytes, len(report_payload))
            self.assertEqual(parquet_audit.artifact_kind, "parquet")
        corrupt_grant = self.client.post(
            "/v1/reports/attempt-download/export-grants",
            params={"cluster_id": "cluster-a"}, headers=approval_headers,
            json={"artifact_kind": "report", "expires_in_seconds": 600,
                  "reason": "verify corrupt-artifact failure path"},
        )
        self.assertEqual(corrupt_grant.status_code, 201)
        (self.object_root / report_key).write_bytes(b"tampered")
        corrupt = self.client.get(
            "/v1/reports/attempt-download/artifact",
            params={"cluster_id": "cluster-a", "grant_id": corrupt_grant.json()["grant_id"]},
            headers=evidence_headers,
        )
        self.assertEqual(corrupt.status_code, 503)
        self.assertEqual(
            len(self.client.get(
                "/v1/evidence-downloads",
                params={"cluster_id": "cluster-a", "attempt_id": "attempt-download"},
                headers=evidence_headers,
            ).json()),
            2,
        )
        expired_grant = self.client.post(
            "/v1/reports/attempt-download/export-grants",
            params={"cluster_id": "cluster-a"}, headers=approval_headers,
            json={"artifact_kind": "parquet", "expires_in_seconds": 600,
                  "reason": "verify expiry fence"},
        )
        self.assertEqual(expired_grant.status_code, 201)
        with sessions.begin() as session:
            stored_grant = session.get(
                EvidenceExportGrant, expired_grant.json()["grant_id"]
            )
            assert stored_grant is not None
            stored_grant.expires_at = now - timedelta(seconds=1)
        expired = self.client.get(
            "/v1/reports/attempt-download/artifact",
            params={"cluster_id": "cluster-a", "grant_id": expired_grant.json()["grant_id"]},
            headers=evidence_headers,
        )
        self.assertEqual(expired.status_code, 409)
        self.assertEqual(expired.json()["detail"]["code"], "evidence_export_grant_expired")
        expired_cancellation = self.client.post(
            f"/v1/evidence-export-grants/{expired_grant.json()['grant_id']}/cancellation",
            params={"cluster_id": "cluster-a"},
            headers=approval_headers,
            json={"reason": "too late to revoke"},
        )
        self.assertEqual(expired_cancellation.status_code, 409)
        self.assertEqual(
            expired_cancellation.json()["detail"]["code"],
            "evidence_export_grant_expired",
        )
        deletion_grant = self.client.post(
            "/v1/reports/attempt-download/export-grants",
            params={"cluster_id": "cluster-a"}, headers=approval_headers,
            json={"artifact_kind": "parquet", "expires_in_seconds": 600,
                  "reason": "verify deletion fence"},
        )
        self.assertEqual(deletion_grant.status_code, 201)
        with sessions.begin() as session:
            generation = session.get(
                AttemptGeneration, ("tenant-a", "cluster-a", "attempt-download")
            )
            assert generation is not None
            generation.generation = 1
            generation.deleted_at = now
        engine.dispose()
        deleted = self.client.get(
            "/v1/reports/attempt-download/artifact",
            params={"cluster_id": "cluster-a", "grant_id": deletion_grant.json()["grant_id"]},
            headers=evidence_headers,
        )
        self.assertEqual(deleted.status_code, 404)

    def test_rank_aggregates_are_bounded_to_an_authorized_report(self) -> None:
        payload = (
            b'{"schema_version":2,"rank":0,"hostname":"node-a","world_size":2,'
            b'"runtime_ns":100,"mpi_time_ns":20,"mpi_calls":4,'
            b'"request_completions":1,"failed_calls":0,"complete":true,'
            b'"capture_state":"finalized"}\n'
            b'{"schema_version":2,"rank":1,"hostname":"node-b","world_size":2,'
            b'"runtime_ns":120,"mpi_time_ns":40,"mpi_calls":6,'
            b'"request_completions":2,"failed_calls":1,"complete":true,'
            b'"capture_state":"finalized"}\n'
        )
        artifact = build_normalized_parquet(
            tenant_id="tenant-a",
            cluster_id="cluster-a",
            attempt_id="attempt-ranks",
            segments=[
                ParquetSegment(
                    receipt_id="receipt-ranks",
                    payload_sha256="a" * 64,
                    expected_records=2,
                    payload=payload,
                )
            ],
        )
        parquet_digest = hashlib.sha256(artifact.payload).hexdigest()
        object_key = "reports/test/ranks.parquet"
        LocalObjectStore(self.object_root).put_verified(
            object_key, artifact.payload, parquet_digest
        )
        now = datetime(2026, 9, 28, 12, 0, tzinfo=timezone.utc)
        engine = build_engine(self.database_url)
        sessions = build_session_factory(engine)
        with sessions.begin() as session:
            session.add(
                AttemptGeneration(
                    tenant_id="tenant-a",
                    cluster_id="cluster-a",
                    attempt_id="attempt-ranks",
                    generation=0,
                    deleted_at=None,
                )
            )
            session.add(
                ReportRevision(
                    revision_id="revision-ranks",
                    tenant_id="tenant-a",
                    cluster_id="cluster-a",
                    attempt_id="attempt-ranks",
                    deletion_generation=0,
                    revision_number=1,
                    input_fingerprint="4" * 64,
                    segment_count=1,
                    record_count=2,
                    report_object_key="reports/test/ranks.json",
                    report_sha256="5" * 64,
                    parquet_object_key=object_key,
                    parquet_sha256=parquet_digest,
                    parquet_schema_version="normalized-record-v2",
                    parquet_row_count=2,
                    builder_version="attempt-manifest-v1",
                    created_at=now,
                )
            )
            session.add(
                ReportHead(
                    tenant_id="tenant-a",
                    cluster_id="cluster-a",
                    attempt_id="attempt-ranks",
                    deletion_generation=0,
                    revision_number=1,
                    revision_id="revision-ranks",
                    input_fingerprint="4" * 64,
                    updated_at=now,
                )
            )
        engine.dispose()
        headers = {"authorization": f"Bearer {self.token}"}

        allowed = self.client.get(
            "/v1/reports/attempt-ranks/rank-aggregates",
            params={"cluster_id": "cluster-a"},
            headers=headers,
        )
        denied = self.client.get(
            "/v1/reports/attempt-ranks/rank-aggregates",
            params={"cluster_id": "cluster-b"},
            headers=headers,
        )

        self.assertEqual(allowed.status_code, 200)
        self.assertEqual(allowed.json()["rank_count"], 2)
        self.assertEqual(allowed.json()["runtime_median_ns"], 110)
        self.assertEqual(allowed.json()["mpi_calls_total"], 10)
        self.assertEqual(allowed.json()["coverage_status"], "complete")
        self.assertEqual(denied.status_code, 404)


if __name__ == "__main__":
    unittest.main()
