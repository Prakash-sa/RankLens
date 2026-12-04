"""Admission integration tests against a migrated PostgreSQL catalog."""

import base64
import hashlib
import os
import tempfile
import unittest
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier

from sqlalchemy import select

from ranklens_enterprise.contracts import SegmentUpload
from ranklens_enterprise.database import (
    AttemptRecord, OutboxRecord, SegmentManifest, assert_schema_ready,
    build_engine, build_session_factory,
)
from ranklens_enterprise.ingestion import AdmissionConflict, IngestionService
from ranklens_enterprise.settings import MachinePrincipal
from ranklens_enterprise.storage import LocalObjectStore


class PostgresAdmissionTests(unittest.TestCase):
    def test_concurrent_identical_uploads_share_one_durable_receipt(self) -> None:
        database_url = os.getenv("RANKLENS_TEST_POSTGRES_URL")
        if not database_url:
            self.skipTest("requires a disposable migrated PostgreSQL database")
        engine = build_engine(database_url)
        self.addCleanup(engine.dispose)
        self.assertEqual(engine.dialect.name, "postgresql")
        assert_schema_ready(engine)
        sessions = build_session_factory(engine)
        tenant = f"admission-test-{uuid.uuid4()}"
        principal = MachinePrincipal(tenant, frozenset({"cluster"}), "test-agent")
        payload = b'{"sample":1}\n'
        segment = SegmentUpload(
            cluster_id="cluster", attempt_id="attempt", producer_id="agent",
            transport_epoch="epoch", stream_id="summary", first_sequence=0,
            last_sequence=0, record_count=1, deletion_generation=0,
            expanded_size_bytes=len(payload),
            payload_sha256=hashlib.sha256(payload).hexdigest(),
            payload_base64=base64.b64encode(payload).decode("ascii"),
        )
        reserved = Barrier(2, timeout=10)

        class ConcurrentObjectStore(LocalObjectStore):
            def put_verified(self, object_key: str, payload: bytes, sha256: str) -> None:
                # Both uploads must reach the object write before either can commit.
                reserved.wait()
                super().put_verified(object_key, payload, sha256)

        with tempfile.TemporaryDirectory() as temporary:
            store = ConcurrentObjectStore(Path(temporary))
            service = IngestionService(sessions, store)
            with ThreadPoolExecutor(max_workers=2) as pool:
                uploads = [pool.submit(service.admit, principal, segment) for _ in range(2)]
                first, second = [upload.result(timeout=20) for upload in uploads]
            self.assertEqual(first.receipt_id, second.receipt_id)
            self.assertCountEqual([first.replayed, second.replayed], [False, True])
            self.assertEqual(service.admit(principal, segment).receipt_id, first.receipt_id)
            with self.assertRaises(AdmissionConflict) as conflict:
                service.admit(principal, segment.model_copy(update={"attempt_id": "other"}))
            self.assertEqual(conflict.exception.code, "attempt_identity_conflict")
            self.assertTrue(store.exists_verified(first.object_key, segment.payload_sha256))

        with sessions() as session:
            manifests = session.scalars(select(SegmentManifest).filter_by(tenant_id=tenant))
            self.assertEqual([row.receipt_id for row in manifests], [first.receipt_id])
            events = session.scalars(select(OutboxRecord).filter_by(tenant_id=tenant))
            self.assertEqual([row.aggregate_id for row in events], [first.receipt_id])
            attempt = session.get(AttemptRecord, (tenant, "cluster", "attempt"))
            self.assertIsNotNone(attempt)
            self.assertEqual((attempt.segment_count, attempt.record_count), (1, 1))
