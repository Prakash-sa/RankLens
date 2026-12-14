"""Idempotent object-plus-manifest admission service."""

from __future__ import annotations

import base64
import binascii
import hashlib
import json
import re
import uuid
import zlib
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Callable, Optional

from sqlalchemy import and_, or_, select
from sqlalchemy.orm import Session, sessionmaker

from .contracts import DurableReceipt, ReceiptView, SegmentUpload
from .database import (
    AdmissionReservation,
    AttemptDeletion,
    AttemptGeneration,
    AttemptHold,
    AttemptRecord,
    OutboxRecord,
    RetentionPolicyBackfill,
    RetentionPolicyBackfillItem,
    RetentionPolicyCancellation,
    RetentionPolicyRevision,
    SegmentManifest,
    lock_stream,
    utc_now,
)
from .settings import MachinePrincipal
from .storage import ImmutableObjectStore, ObjectIntegrityError


class AdmissionError(RuntimeError):
    def __init__(self, code: str, message: str, *, status_code: int = 400, retriable: bool = False):
        super().__init__(message)
        self.code = code
        self.status_code = status_code
        self.retriable = retriable


class AdmissionConflict(AdmissionError):
    def __init__(self, code: str, message: str, *, retriable: bool = False):
        super().__init__(code, message, status_code=409, retriable=retriable)


class DeletionHeldError(RuntimeError):
    def __init__(self, hold_ids: tuple[str, ...]):
        super().__init__("attempt deletion is blocked by an active retention hold")
        self.hold_ids = hold_ids


@dataclass(frozen=True)
class PreparedPayload:
    content: bytes
    object_key: str


@dataclass(frozen=True)
class RetentionPolicyDecision:
    tenant_id: str
    cluster_id: str
    version: int
    logical_case_id: Optional[str]
    retention_seconds: int
    created_by_credential_id: str
    created_at: datetime
    effective_at: datetime


@dataclass(frozen=True)
class RetentionPolicyBackfillDecision:
    tenant_id: str
    cluster_id: str
    policy_version: int
    logical_case_id: Optional[str]
    candidate_digest: str
    eligible_attempts: int
    due_attempts: int
    updated_attempts: int
    source_policy_version: Optional[int] = None
    reason: Optional[str] = None
    backfill_id: Optional[str] = None
    requested_by_credential_id: Optional[str] = None
    requested_at: Optional[datetime] = None


@dataclass(frozen=True)
class RetentionPolicyCancellationDecision:
    tenant_id: str
    cluster_id: str
    policy_version: int
    reason: str
    cancelled_by_credential_id: str
    cancelled_at: datetime


class IngestionService:
    _ACTOR_CREDENTIAL_ID = re.compile(r"^[A-Za-z0-9_.:-]{1,128}$")
    _SCOPE_ID = re.compile(r"^[A-Za-z0-9_.:-]{1,128}$")

    def __init__(
        self,
        sessions: sessionmaker[Session],
        objects: ImmutableObjectStore,
        *,
        max_expanded_segment_bytes: int = 8 * 1024 * 1024,
        default_retention_seconds: int = 0,
        clock: Callable[[], datetime] = utc_now,
    ):
        if default_retention_seconds != 0 and not 3600 <= default_retention_seconds <= 315360000:
            raise ValueError(
                "default_retention_seconds must be 0 or within [3600, 315360000]"
            )
        self._sessions = sessions
        self._objects = objects
        self._max_expanded = max_expanded_segment_bytes
        self._default_retention_seconds = default_retention_seconds
        self._clock = clock

    @staticmethod
    def _stream_identity(tenant_id: str, segment: SegmentUpload) -> str:
        return ":".join(
            (
                tenant_id,
                segment.cluster_id,
                segment.producer_id,
                segment.transport_epoch,
                segment.stream_id,
            )
        )

    @staticmethod
    def _attempt_identity(tenant_id: str, segment: SegmentUpload) -> str:
        return ":".join((tenant_id, segment.cluster_id, segment.attempt_id))

    @staticmethod
    def _range_filter(tenant_id: str, segment: SegmentUpload):
        return and_(
            SegmentManifest.tenant_id == tenant_id,
            SegmentManifest.cluster_id == segment.cluster_id,
            SegmentManifest.producer_id == segment.producer_id,
            SegmentManifest.transport_epoch == segment.transport_epoch,
            SegmentManifest.stream_id == segment.stream_id,
        )

    @staticmethod
    def _exact_filter(tenant_id: str, segment: SegmentUpload):
        return and_(
            IngestionService._range_filter(tenant_id, segment),
            SegmentManifest.first_sequence == segment.first_sequence,
            SegmentManifest.last_sequence == segment.last_sequence,
        )

    def _prepare_payload(self, tenant_id: str, segment: SegmentUpload) -> PreparedPayload:
        if segment.expanded_size_bytes > self._max_expanded:
            raise AdmissionError("segment_too_large", "expanded segment exceeds site policy", status_code=413)
        try:
            payload = base64.b64decode(segment.payload_base64, validate=True)
        except (binascii.Error, ValueError) as exc:
            raise AdmissionError("invalid_payload_encoding", "payload_base64 is invalid") from exc
        if segment.compression == "gzip":
            decoder = zlib.decompressobj(wbits=31)
            try:
                # One byte beyond the declared size identifies oversized
                # output without expanding the rest of the stream.
                payload = decoder.decompress(payload, segment.expanded_size_bytes + 1)
            except zlib.error as exc:
                raise AdmissionError("invalid_compressed_payload", "invalid gzip member") from exc
            if len(payload) > segment.expanded_size_bytes:
                raise AdmissionError("expanded_size_mismatch", "gzip output exceeds expanded_size_bytes")
            if not decoder.eof or decoder.unused_data:
                raise AdmissionError(
                    "invalid_compressed_payload", "expected exactly one complete gzip member"
                )
        if len(payload) != segment.expanded_size_bytes:
            raise AdmissionError("expanded_size_mismatch", "expanded_size_bytes does not match payload")
        digest = hashlib.sha256(payload).hexdigest()
        if digest != segment.payload_sha256:
            raise AdmissionError("payload_digest_mismatch", "payload_sha256 does not match payload")
        records = 0
        for line_number, line in enumerate(payload.splitlines(), start=1):
            if not line.strip():
                continue
            records += 1
            try:
                value = json.loads(line)
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise AdmissionError(
                    "invalid_ndjson", f"payload record {line_number} is not valid JSON"
                ) from exc
            if not isinstance(value, dict):
                raise AdmissionError(
                    "invalid_ndjson_record", f"payload record {line_number} must be an object"
                )
        if records != segment.record_count:
            raise AdmissionError(
                "record_count_mismatch", "record_count does not match nonempty NDJSON records"
            )

        tenant_bucket = hashlib.sha256(tenant_id.encode("utf-8")).hexdigest()[:16]
        cluster_bucket = hashlib.sha256(segment.cluster_id.encode("utf-8")).hexdigest()[:16]
        object_key = f"v2/{tenant_bucket}/{cluster_bucket}/{digest[:2]}/{digest}.segment"
        return PreparedPayload(payload, object_key)

    def _assert_scope(self, principal: MachinePrincipal, segment: SegmentUpload) -> None:
        if segment.cluster_id not in principal.clusters:
            raise AdmissionError(
                "cluster_forbidden",
                "machine principal is not authorized for this cluster",
                status_code=403,
            )

    @staticmethod
    def _current_generation(session: Session, tenant_id: str, segment: SegmentUpload) -> int:
        state = session.get(
            AttemptGeneration, (tenant_id, segment.cluster_id, segment.attempt_id)
        )
        if state is None:
            state = AttemptGeneration(
                tenant_id=tenant_id,
                cluster_id=segment.cluster_id,
                attempt_id=segment.attempt_id,
                generation=0,
                deleted_at=None,
            )
            session.add(state)
            session.flush()
        if state.deleted_at is not None:
            raise AdmissionConflict("attempt_deleted", "attempt no longer accepts telemetry")
        return state.generation

    @staticmethod
    def _receipt(manifest: SegmentManifest, *, replayed: bool) -> DurableReceipt:
        return DurableReceipt(
            receipt_id=manifest.receipt_id,
            replayed=replayed,
            object_key=manifest.object_key,
            payload_sha256=manifest.payload_sha256,
            committed_at=manifest.committed_at,
        )

    def _record_admission(
        self,
        session: Session,
        tenant_id: str,
        segment: SegmentUpload,
        committed_at: datetime,
    ) -> None:
        identity = (tenant_id, segment.cluster_id, segment.attempt_id)
        record = session.get(AttemptRecord, identity)
        bindings = {
            "workflow_execution_id": segment.workflow_execution_id,
            "logical_case_id": segment.logical_case_id,
            "scheduler_source_identity": segment.scheduler_source_identity,
        }
        if record is None:
            cancellation_exists = (
                select(RetentionPolicyCancellation.policy_version)
                .where(
                    RetentionPolicyCancellation.tenant_id
                    == RetentionPolicyRevision.tenant_id,
                    RetentionPolicyCancellation.cluster_id
                    == RetentionPolicyRevision.cluster_id,
                    RetentionPolicyCancellation.policy_version
                    == RetentionPolicyRevision.version,
                )
                .exists()
            )
            policy = session.scalar(
                select(RetentionPolicyRevision)
                .where(
                    RetentionPolicyRevision.tenant_id == tenant_id,
                    RetentionPolicyRevision.cluster_id == segment.cluster_id,
                    RetentionPolicyRevision.effective_at <= committed_at,
                    or_(
                        RetentionPolicyRevision.logical_case_id.is_(None),
                        RetentionPolicyRevision.logical_case_id
                        == segment.logical_case_id,
                    ),
                    ~cancellation_exists,
                )
                .order_by(
                    RetentionPolicyRevision.logical_case_id.is_not(None).desc(),
                    RetentionPolicyRevision.version.desc(),
                )
                .limit(1)
            )
            retention_seconds = (
                policy.retention_seconds
                if policy is not None
                else self._default_retention_seconds
            )
            session.add(
                AttemptRecord(
                    tenant_id=tenant_id,
                    cluster_id=segment.cluster_id,
                    attempt_id=segment.attempt_id,
                    **bindings,
                    scheduler_state="unknown",
                    scheduler_observed_at=None,
                    first_admitted_at=committed_at,
                    last_admitted_at=committed_at,
                    retention_expires_at=(
                        committed_at + timedelta(seconds=retention_seconds)
                        if retention_seconds > 0
                        else None
                    ),
                    retention_policy_version=(
                        policy.version if policy is not None else None
                    ),
                    segment_count=1,
                    record_count=segment.record_count,
                )
            )
            return
        for field, supplied in bindings.items():
            existing = getattr(record, field)
            if supplied is not None and existing is not None and supplied != existing:
                raise AdmissionConflict(
                    "attempt_identity_conflict",
                    f"{field} conflicts with the durable attempt identity",
                )
            if existing is None and supplied is not None:
                setattr(record, field, supplied)
        record.last_admitted_at = committed_at
        record.segment_count += 1
        record.record_count += segment.record_count

    def create_retention_policy_revision(
        self,
        tenant_id: str,
        cluster_id: str,
        retention_seconds: int,
        created_by_credential_id: str,
        effective_at: Optional[datetime] = None,
        logical_case_id: Optional[str] = None,
    ) -> RetentionPolicyDecision:
        if retention_seconds != 0 and not 3600 <= retention_seconds <= 315360000:
            raise ValueError(
                "retention_seconds must be 0 or within [3600, 315360000]"
            )
        if self._ACTOR_CREDENTIAL_ID.fullmatch(created_by_credential_id) is None:
            raise ValueError("retention policy credential ID is invalid")
        if not cluster_id or len(cluster_id) > 128:
            raise ValueError("cluster ID is invalid")
        if (
            logical_case_id is not None
            and self._SCOPE_ID.fullmatch(logical_case_id) is None
        ):
            raise ValueError("logical case ID is invalid")
        now = self._clock()
        if effective_at is None:
            effective_at = now
        elif effective_at.tzinfo is None or effective_at.utcoffset() is None:
            raise ValueError("effective_at must include a UTC offset")
        else:
            effective_at = effective_at.astimezone(timezone.utc)
        if effective_at > now + timedelta(days=366):
            raise ValueError("effective_at cannot be more than 366 days in the future")
        with self._sessions.begin() as session:
            lock_stream(session, f"retention-policy:{tenant_id}:{cluster_id}")
            latest = session.scalar(
                select(RetentionPolicyRevision)
                .where(
                    RetentionPolicyRevision.tenant_id == tenant_id,
                    RetentionPolicyRevision.cluster_id == cluster_id,
                )
                .order_by(RetentionPolicyRevision.version.desc())
                .limit(1)
            )
            version = 1 if latest is None else latest.version + 1
            policy = RetentionPolicyRevision(
                tenant_id=tenant_id,
                cluster_id=cluster_id,
                version=version,
                logical_case_id=logical_case_id,
                retention_seconds=retention_seconds,
                created_by_credential_id=created_by_credential_id,
                created_at=now,
                effective_at=effective_at,
            )
            session.add(policy)
            session.flush()
            return RetentionPolicyDecision(
                tenant_id=tenant_id,
                cluster_id=cluster_id,
                version=version,
                logical_case_id=logical_case_id,
                retention_seconds=retention_seconds,
                created_by_credential_id=created_by_credential_id,
                created_at=now,
                effective_at=effective_at,
            )

    def cancel_retention_policy_revision(
        self,
        tenant_id: str,
        cluster_id: str,
        policy_version: int,
        reason: str,
        cancelled_by_credential_id: str,
    ) -> RetentionPolicyCancellationDecision:
        reason = reason.strip()
        if not reason or len(reason) > 512:
            raise ValueError(
                "cancellation reason must contain between 1 and 512 characters"
            )
        if self._ACTOR_CREDENTIAL_ID.fullmatch(cancelled_by_credential_id) is None:
            raise ValueError("cancelling credential ID is invalid")
        now = self._clock()
        identity = (tenant_id, cluster_id, policy_version)
        with self._sessions.begin() as session:
            lock_stream(session, f"retention-policy:{tenant_id}:{cluster_id}")
            policy = session.get(RetentionPolicyRevision, identity)
            if policy is None:
                raise ValueError("retention policy revision does not exist")
            existing = session.get(RetentionPolicyCancellation, identity)
            if existing is not None:
                if (
                    existing.reason != reason
                    or existing.cancelled_by_credential_id
                    != cancelled_by_credential_id
                ):
                    raise ValueError(
                        "retention policy revision already has a different cancellation"
                    )
                return RetentionPolicyCancellationDecision(
                    tenant_id=existing.tenant_id,
                    cluster_id=existing.cluster_id,
                    policy_version=existing.policy_version,
                    reason=existing.reason,
                    cancelled_by_credential_id=existing.cancelled_by_credential_id,
                    cancelled_at=existing.cancelled_at,
                )
            if self._retention_deadline_is_due(policy.effective_at, now):
                raise ValueError(
                    "retention policy revision cannot be cancelled after it is effective"
                )
            cancellation = RetentionPolicyCancellation(
                tenant_id=tenant_id,
                cluster_id=cluster_id,
                policy_version=policy_version,
                reason=reason,
                cancelled_by_credential_id=cancelled_by_credential_id,
                cancelled_at=now,
            )
            session.add(cancellation)
            return RetentionPolicyCancellationDecision(
                tenant_id=tenant_id,
                cluster_id=cluster_id,
                policy_version=policy_version,
                reason=reason,
                cancelled_by_credential_id=cancelled_by_credential_id,
                cancelled_at=now,
            )

    @staticmethod
    def _retention_deadline_is_due(deadline: datetime, now: datetime) -> bool:
        if deadline.tzinfo is None and now.tzinfo is not None:
            now = now.replace(tzinfo=None)
        elif deadline.tzinfo is not None and now.tzinfo is None:
            now = now.replace(tzinfo=deadline.tzinfo)
        return deadline <= now

    @staticmethod
    def _retention_backfill_policy(
        session: Session,
        tenant_id: str,
        cluster_id: str,
        policy_version: int,
        now: datetime,
    ) -> RetentionPolicyRevision:
        policy = session.get(
            RetentionPolicyRevision,
            (tenant_id, cluster_id, policy_version),
        )
        if policy is None:
            raise ValueError("retention policy revision does not exist")
        if session.get(
            RetentionPolicyCancellation,
            (tenant_id, cluster_id, policy_version),
        ) is not None:
            raise ValueError("retention policy revision is cancelled")
        if not IngestionService._retention_deadline_is_due(policy.effective_at, now):
            raise ValueError("retention policy revision is not yet effective")
        return policy

    @staticmethod
    def _retention_backfill_candidates(
        session: Session,
        tenant_id: str,
        cluster_id: str,
        max_attempts: int,
        logical_case_id: Optional[str],
        source_policy_version: Optional[int],
    ) -> list[AttemptRecord]:
        deletion_exists = (
            select(AttemptDeletion.attempt_id)
            .where(
                AttemptDeletion.tenant_id == AttemptRecord.tenant_id,
                AttemptDeletion.cluster_id == AttemptRecord.cluster_id,
                AttemptDeletion.attempt_id == AttemptRecord.attempt_id,
            )
            .exists()
        )
        filters = [
            AttemptRecord.tenant_id == tenant_id,
            AttemptRecord.cluster_id == cluster_id,
            ~deletion_exists,
        ]
        if source_policy_version is None:
            filters.append(AttemptRecord.retention_policy_version.is_(None))
        else:
            filters.append(
                AttemptRecord.retention_policy_version == source_policy_version
            )
        if logical_case_id is not None:
            filters.append(AttemptRecord.logical_case_id == logical_case_id)
        attempts = list(
            session.scalars(
                select(AttemptRecord)
                .where(*filters)
                .order_by(AttemptRecord.attempt_id)
                .limit(max_attempts + 1)
            )
        )
        if len(attempts) > max_attempts:
            raise ValueError(
                "eligible attempts exceed max_attempts; increase the explicit bound"
            )
        return attempts

    @staticmethod
    def _retention_backfill_candidate_digest(
        attempts: list[AttemptRecord],
    ) -> str:
        def timestamp(value: Optional[datetime]) -> Optional[str]:
            if value is None:
                return None
            if value.tzinfo is None:
                value = value.replace(tzinfo=timezone.utc)
            return value.astimezone(timezone.utc).isoformat()

        candidates = [
            {
                "attempt_id": attempt.attempt_id,
                "first_admitted_at": timestamp(attempt.first_admitted_at),
                "retention_policy_version": attempt.retention_policy_version,
                "retention_expires_at": timestamp(attempt.retention_expires_at),
            }
            for attempt in attempts
        ]
        encoded = json.dumps(
            candidates, sort_keys=True, separators=(",", ":")
        ).encode("utf-8")
        return hashlib.sha256(encoded).hexdigest()

    def _retention_backfill_decision(
        self,
        session: Session,
        tenant_id: str,
        cluster_id: str,
        policy_version: int,
        max_attempts: int,
        now: datetime,
        source_policy_version: Optional[int],
        reason: Optional[str],
    ) -> tuple[RetentionPolicyRevision, list[AttemptRecord], int, str]:
        if not 1 <= max_attempts <= 1000:
            raise ValueError("max_attempts must be within [1, 1000]")
        policy = self._retention_backfill_policy(
            session, tenant_id, cluster_id, policy_version, now
        )
        if source_policy_version == policy_version:
            raise ValueError("source and target policy revisions must differ")
        if source_policy_version is not None:
            if reason is None or not reason.strip() or len(reason.strip()) > 512:
                raise ValueError(
                    "versioned migration requires a reason between 1 and 512 characters"
                )
            source_policy = session.get(
                RetentionPolicyRevision,
                (tenant_id, cluster_id, source_policy_version),
            )
            if source_policy is None:
                raise ValueError("source retention policy revision does not exist")
            if source_policy.logical_case_id != policy.logical_case_id:
                raise ValueError(
                    "source and target policy revisions must have the same scope"
                )
        elif reason is not None:
            raise ValueError("legacy backfill cannot include a migration reason")
        attempts = self._retention_backfill_candidates(
            session,
            tenant_id,
            cluster_id,
            max_attempts,
            policy.logical_case_id,
            source_policy_version,
        )
        due_attempts = 0
        if policy.retention_seconds > 0:
            for attempt in attempts:
                deadline = attempt.first_admitted_at + timedelta(
                    seconds=policy.retention_seconds
                )
                if self._retention_deadline_is_due(deadline, now):
                    due_attempts += 1
        return (
            policy,
            attempts,
            due_attempts,
            self._retention_backfill_candidate_digest(attempts),
        )

    def preview_retention_policy_backfill(
        self,
        tenant_id: str,
        cluster_id: str,
        policy_version: int,
        max_attempts: int,
        source_policy_version: Optional[int] = None,
        reason: Optional[str] = None,
    ) -> RetentionPolicyBackfillDecision:
        now = self._clock()
        with self._sessions() as session:
            policy, attempts, due_attempts, candidate_digest = (
                self._retention_backfill_decision(
                    session,
                    tenant_id,
                    cluster_id,
                    policy_version,
                    max_attempts,
                    now,
                    source_policy_version,
                    reason,
                )
            )
            return RetentionPolicyBackfillDecision(
                tenant_id=tenant_id,
                cluster_id=cluster_id,
                policy_version=policy_version,
                logical_case_id=policy.logical_case_id,
                candidate_digest=candidate_digest,
                eligible_attempts=len(attempts),
                due_attempts=due_attempts,
                updated_attempts=0,
                source_policy_version=source_policy_version,
                reason=reason.strip() if reason is not None else None,
            )

    def apply_retention_policy_backfill(
        self,
        tenant_id: str,
        cluster_id: str,
        policy_version: int,
        max_attempts: int,
        expected_eligible_attempts: int,
        expected_due_attempts: int,
        expected_candidate_digest: str,
        requested_by_credential_id: str,
        source_policy_version: Optional[int] = None,
        reason: Optional[str] = None,
    ) -> RetentionPolicyBackfillDecision:
        if self._ACTOR_CREDENTIAL_ID.fullmatch(requested_by_credential_id) is None:
            raise ValueError("retention policy credential ID is invalid")
        if expected_eligible_attempts < 0 or expected_due_attempts < 0:
            raise ValueError("expected attempt counts cannot be negative")
        if re.fullmatch(r"[0-9a-f]{64}", expected_candidate_digest) is None:
            raise ValueError("expected candidate digest must be a lowercase SHA-256")
        now = self._clock()
        with self._sessions.begin() as session:
            lock_stream(session, f"retention-policy-backfill:{tenant_id}:{cluster_id}")
            policy, attempts, due_attempts, candidate_digest = (
                self._retention_backfill_decision(
                    session,
                    tenant_id,
                    cluster_id,
                    policy_version,
                    max_attempts,
                    now,
                    source_policy_version,
                    reason,
                )
            )
            for attempt in attempts:
                lock_stream(
                    session,
                    f"attempt:{tenant_id}:{cluster_id}:{attempt.attempt_id}",
                )
            policy, attempts, due_attempts, candidate_digest = (
                self._retention_backfill_decision(
                    session,
                    tenant_id,
                    cluster_id,
                    policy_version,
                    max_attempts,
                    now,
                    source_policy_version,
                    reason,
                )
            )
            if (
                len(attempts) != expected_eligible_attempts
                or due_attempts != expected_due_attempts
                or candidate_digest != expected_candidate_digest
            ):
                raise ValueError(
                    "retention policy backfill preview is stale; preview again"
                )
            backfill_id = str(uuid.uuid4())
            for attempt in attempts:
                new_expires_at = (
                    attempt.first_admitted_at
                    + timedelta(seconds=policy.retention_seconds)
                    if policy.retention_seconds > 0
                    else None
                )
                session.add(
                    RetentionPolicyBackfillItem(
                        backfill_id=backfill_id,
                        attempt_id=attempt.attempt_id,
                        tenant_id=tenant_id,
                        cluster_id=cluster_id,
                        previous_policy_version=attempt.retention_policy_version,
                        previous_expires_at=attempt.retention_expires_at,
                        new_policy_version=policy.version,
                        new_expires_at=new_expires_at,
                    )
                )
                attempt.retention_policy_version = policy.version
                attempt.retention_expires_at = new_expires_at
            session.add(
                RetentionPolicyBackfill(
                    backfill_id=backfill_id,
                    tenant_id=tenant_id,
                    cluster_id=cluster_id,
                    policy_version=policy.version,
                    source_policy_version=source_policy_version,
                    reason=reason.strip() if reason is not None else None,
                    candidate_digest=candidate_digest,
                    eligible_attempts=len(attempts),
                    due_attempts=due_attempts,
                    updated_attempts=len(attempts),
                    requested_by_credential_id=requested_by_credential_id,
                    requested_at=now,
                )
            )
            return RetentionPolicyBackfillDecision(
                tenant_id=tenant_id,
                cluster_id=cluster_id,
                policy_version=policy.version,
                logical_case_id=policy.logical_case_id,
                candidate_digest=candidate_digest,
                eligible_attempts=len(attempts),
                due_attempts=due_attempts,
                updated_attempts=len(attempts),
                source_policy_version=source_policy_version,
                reason=reason.strip() if reason is not None else None,
                backfill_id=backfill_id,
                requested_by_credential_id=requested_by_credential_id,
                requested_at=now,
            )

    def admit(self, principal: MachinePrincipal, segment: SegmentUpload) -> DurableReceipt:
        self._assert_scope(principal, segment)
        prepared = self._prepare_payload(principal.tenant_id, segment)
        stream_identity = self._stream_identity(principal.tenant_id, segment)
        attempt_identity = self._attempt_identity(principal.tenant_id, segment)
        reservation_id: Optional[str] = None

        with self._sessions.begin() as session:
            lock_stream(session, f"attempt:{attempt_identity}")
            lock_stream(session, f"stream:{stream_identity}")
            lock_stream(session, f"object:{prepared.object_key}")
            generation = self._current_generation(session, principal.tenant_id, segment)
            if generation != segment.deletion_generation:
                raise AdmissionConflict(
                    "stale_deletion_generation",
                    "segment was captured under an obsolete deletion generation",
                )

            exact = session.scalar(select(SegmentManifest).where(self._exact_filter(principal.tenant_id, segment)))
            if exact is not None:
                if exact.attempt_id != segment.attempt_id:
                    raise AdmissionConflict("attempt_identity_conflict", "sequence range belongs to a different attempt")
                if exact.payload_sha256 != segment.payload_sha256:
                    raise AdmissionConflict("range_digest_conflict", "sequence range already has different content")
                return self._receipt(exact, replayed=True)

            overlap = session.scalar(
                select(SegmentManifest).where(
                    self._range_filter(principal.tenant_id, segment),
                    SegmentManifest.first_sequence <= segment.last_sequence,
                    SegmentManifest.last_sequence >= segment.first_sequence,
                )
            )
            if overlap is not None:
                raise AdmissionConflict("sequence_overlap", "segment overlaps an admitted sequence range")

            reservation = session.scalar(
                select(AdmissionReservation).where(
                    AdmissionReservation.tenant_id == principal.tenant_id,
                    AdmissionReservation.cluster_id == segment.cluster_id,
                    AdmissionReservation.producer_id == segment.producer_id,
                    AdmissionReservation.transport_epoch == segment.transport_epoch,
                    AdmissionReservation.stream_id == segment.stream_id,
                    AdmissionReservation.first_sequence == segment.first_sequence,
                    AdmissionReservation.last_sequence == segment.last_sequence,
                )
            )
            if reservation is not None:
                if reservation.state == "committed":
                    raise AdmissionConflict(
                        "catalog_inconsistent",
                        "committed reservation is missing its manifest",
                        retriable=True,
                    )
                if reservation.state == "reserved":
                    if reservation.attempt_id != segment.attempt_id:
                        raise AdmissionConflict("attempt_identity_conflict", "reserved sequence range belongs to a different attempt")
                    if reservation.payload_sha256 != segment.payload_sha256:
                        raise AdmissionConflict(
                            "reservation_digest_conflict",
                            "active range has different content",
                        )
                    reservation_id = reservation.reservation_id
                else:
                    # Terminal reservations never own the range. Removing the
                    # old row gives a retry a new identity, fencing any delayed
                    # writer that still holds the former reservation id.
                    session.delete(reservation)
                    session.flush()
                    reservation = None
            if reservation is None:
                reservation_id = str(uuid.uuid4())
                session.add(
                    AdmissionReservation(
                        reservation_id=reservation_id,
                        tenant_id=principal.tenant_id,
                        cluster_id=segment.cluster_id,
                        attempt_id=segment.attempt_id,
                        credential_id=principal.credential_id,
                        producer_id=segment.producer_id,
                        transport_epoch=segment.transport_epoch,
                        stream_id=segment.stream_id,
                        first_sequence=segment.first_sequence,
                        last_sequence=segment.last_sequence,
                        payload_sha256=segment.payload_sha256,
                        object_key=prepared.object_key,
                        deletion_generation=generation,
                        state="reserved",
                        created_at=utc_now(),
                    )
                )

        try:
            self._objects.put_verified(prepared.object_key, prepared.content, segment.payload_sha256)
        except ObjectIntegrityError as exc:
            raise AdmissionError(
                "object_integrity_error", str(exc), status_code=503, retriable=True
            ) from exc

        with self._sessions.begin() as session:
            lock_stream(session, f"attempt:{attempt_identity}")
            lock_stream(session, f"stream:{stream_identity}")
            lock_stream(session, f"object:{prepared.object_key}")
            generation = self._current_generation(session, principal.tenant_id, segment)
            reservation = session.get(AdmissionReservation, reservation_id)
            if reservation is None or reservation.state not in {"reserved", "committed"}:
                raise AdmissionConflict("reservation_expired", "admission reservation is no longer valid", retriable=True)
            if generation != reservation.deletion_generation or generation != segment.deletion_generation:
                reservation.state = "fenced"
                raise AdmissionConflict(
                    "deletion_fenced_admission",
                    "deletion policy changed while the object was being stored",
                )
            if not self._objects.exists_verified(prepared.object_key, segment.payload_sha256):
                raise AdmissionError("object_missing", "verified object is unavailable", status_code=503, retriable=True)

            existing_overlap = session.scalar(
                select(SegmentManifest).where(
                    self._range_filter(principal.tenant_id, segment),
                    SegmentManifest.first_sequence <= segment.last_sequence,
                    SegmentManifest.last_sequence >= segment.first_sequence,
                )
            )
            if existing_overlap is not None:
                if (
                    existing_overlap.first_sequence == segment.first_sequence
                    and existing_overlap.last_sequence == segment.last_sequence
                    and existing_overlap.payload_sha256 == segment.payload_sha256
                    and existing_overlap.attempt_id == segment.attempt_id
                    and existing_overlap.deletion_generation == generation
                ):
                    reservation.state = "committed"
                    return self._receipt(existing_overlap, replayed=True)
            if reservation.state == "committed":
                raise AdmissionConflict(
                    "catalog_inconsistent", "committed reservation is missing its manifest", retriable=True
                )
            if existing_overlap is not None:
                reservation.state = "conflicted"
                raise AdmissionConflict("sequence_overlap", "segment overlaps an admitted sequence range")

            receipt_id = str(uuid.uuid4())
            committed_at = self._clock()
            manifest = SegmentManifest(
                receipt_id=receipt_id,
                tenant_id=principal.tenant_id,
                cluster_id=segment.cluster_id,
                attempt_id=segment.attempt_id,
                credential_id=reservation.credential_id,
                producer_id=segment.producer_id,
                transport_epoch=segment.transport_epoch,
                stream_id=segment.stream_id,
                first_sequence=segment.first_sequence,
                last_sequence=segment.last_sequence,
                record_count=segment.record_count,
                payload_sha256=segment.payload_sha256,
                object_key=prepared.object_key,
                deletion_generation=generation,
                committed_at=committed_at,
            )
            session.add(manifest)
            self._record_admission(
                session, principal.tenant_id, segment, committed_at
            )
            session.add(
                OutboxRecord(
                    outbox_id=str(uuid.uuid4()),
                    tenant_id=principal.tenant_id,
                    event_type="segment.admitted",
                    aggregate_id=receipt_id,
                    payload_json=json.dumps(
                        {"receipt_id": receipt_id, "attempt_id": segment.attempt_id},
                        separators=(",", ":"),
                        sort_keys=True,
                    ),
                    state="pending",
                    attempts=0,
                    created_at=committed_at,
                )
            )
            reservation.state = "committed"
            session.flush()
            return self._receipt(manifest, replayed=False)

    def get_receipt(self, tenant_id: str, receipt_id: str) -> Optional[ReceiptView]:
        with self._sessions() as session:
            manifest = session.scalar(
                select(SegmentManifest).where(
                    SegmentManifest.receipt_id == receipt_id,
                    SegmentManifest.tenant_id == tenant_id,
                )
            )
            if manifest is None:
                return None
            return ReceiptView(
                **self._receipt(manifest, replayed=False).model_dump(),
                tenant_id=manifest.tenant_id,
                cluster_id=manifest.cluster_id,
                attempt_id=manifest.attempt_id,
                admitted_by_credential_id=manifest.credential_id,
                producer_id=manifest.producer_id,
                transport_epoch=manifest.transport_epoch,
                stream_id=manifest.stream_id,
                first_sequence=manifest.first_sequence,
                last_sequence=manifest.last_sequence,
            )

    @staticmethod
    def _active_hold_ids(
        session: Session, tenant_id: str, cluster_id: str, attempt_id: str
    ) -> tuple[str, ...]:
        return tuple(
            session.scalars(
                select(AttemptHold.hold_id)
                .where(
                    AttemptHold.tenant_id == tenant_id,
                    AttemptHold.cluster_id == cluster_id,
                    AttemptHold.attempt_id == attempt_id,
                    AttemptHold.state == "active",
                )
                .order_by(AttemptHold.hold_id)
            )
        )

    def place_attempt_hold(
        self,
        tenant_id: str,
        cluster_id: str,
        attempt_id: str,
        hold_id: str,
        reason: str,
        *,
        placed_by_credential_id: str = "internal",
    ) -> None:
        try:
            normalized_hold_id = str(uuid.UUID(hold_id))
        except (ValueError, AttributeError) as exc:
            raise ValueError("hold_id must be a canonical UUID") from exc
        if normalized_hold_id != hold_id:
            raise ValueError("hold_id must be a canonical UUID")
        reason = reason.strip()
        if not reason or len(reason) > 512:
            raise ValueError("hold reason must contain between 1 and 512 characters")
        if self._ACTOR_CREDENTIAL_ID.fullmatch(placed_by_credential_id) is None:
            raise ValueError("placing credential ID is invalid")
        identity = (tenant_id, cluster_id, attempt_id)
        with self._sessions.begin() as session:
            lock_stream(session, f"attempt:{':'.join(identity)}")
            if (
                session.get(AttemptRecord, identity) is None
                and session.get(AttemptGeneration, identity) is None
            ):
                raise ValueError("cannot hold an unknown attempt")
            deletion = session.get(AttemptDeletion, identity)
            if deletion is not None and deletion.state == "completed":
                raise ValueError("cannot hold an attempt after erasure completed")
            existing = session.get(AttemptHold, hold_id)
            if existing is not None:
                if (
                    (existing.tenant_id, existing.cluster_id, existing.attempt_id)
                    != identity
                    or existing.reason != reason
                ):
                    raise ValueError("hold_id is already bound to different hold data")
                if existing.state != "active":
                    raise ValueError("a released hold_id cannot be reused")
                return
            session.add(
                AttemptHold(
                    hold_id=hold_id,
                    tenant_id=tenant_id,
                    cluster_id=cluster_id,
                    attempt_id=attempt_id,
                    reason=reason,
                    placed_by_credential_id=placed_by_credential_id,
                    released_by_credential_id=None,
                    state="active",
                    placed_at=utc_now(),
                    released_at=None,
                )
            )
            if deletion is not None:
                deletion.state = "held"
                deletion.lease_owner = None
                deletion.lease_expires_at = None
                deletion.last_error = "physical erasure blocked by retention hold"
                deletion.completed_at = None

    def release_attempt_hold(
        self,
        hold_id: str,
        *,
        released_by_credential_id: str = "internal",
        expected_tenant_id: Optional[str] = None,
        expected_cluster_id: Optional[str] = None,
        expected_attempt_id: Optional[str] = None,
    ) -> bool:
        if self._ACTOR_CREDENTIAL_ID.fullmatch(released_by_credential_id) is None:
            raise ValueError("releasing credential ID is invalid")
        with self._sessions.begin() as session:
            hold = session.get(AttemptHold, hold_id)
            if hold is None or (
                expected_tenant_id is not None
                and (
                    hold.tenant_id != expected_tenant_id
                    or hold.cluster_id != expected_cluster_id
                    or hold.attempt_id != expected_attempt_id
                )
            ):
                raise ValueError("retention hold does not exist")
            identity = (hold.tenant_id, hold.cluster_id, hold.attempt_id)
            lock_stream(session, f"attempt:{':'.join(identity)}")
            if hold.state == "released":
                return False
            hold.state = "released"
            hold.released_at = utc_now()
            hold.released_by_credential_id = released_by_credential_id
            session.flush()
            if self._active_hold_ids(session, *identity):
                return True
            deletion = session.get(AttemptDeletion, identity)
            if deletion is None or deletion.state != "held":
                return True
            generation = session.get(AttemptGeneration, identity)
            now = utc_now()
            if generation is None:
                generation = AttemptGeneration(
                    tenant_id=identity[0],
                    cluster_id=identity[1],
                    attempt_id=identity[2],
                    generation=1,
                    deleted_at=now,
                )
                session.add(generation)
            elif generation.deleted_at is None:
                generation.generation += 1
                generation.deleted_at = now
            deletion.deletion_generation = generation.generation
            deletion.state = "pending"
            deletion.attempts = 0
            deletion.lease_owner = None
            deletion.lease_expires_at = None
            deletion.last_error = None
            deletion.completed_at = None
            return True

    def delete_attempt(self, tenant_id: str, cluster_id: str, attempt_id: str) -> int:
        """Fence new admission for one attempt and return its new generation.

        Physical object/query-store erasure is a separate worker workflow. The
        API intentionally does not expose this administrative primitive yet.
        """

        identity = (tenant_id, cluster_id, attempt_id)
        blocked_holds: tuple[str, ...] = ()
        with self._sessions.begin() as session:
            lock_stream(session, f"attempt:{':'.join(identity)}")
            state = session.get(AttemptGeneration, identity)
            blocked_holds = self._active_hold_ids(session, *identity)
            if blocked_holds:
                now = utc_now()
                if state is None:
                    state = AttemptGeneration(
                        tenant_id=tenant_id,
                        cluster_id=cluster_id,
                        attempt_id=attempt_id,
                        generation=0,
                        deleted_at=None,
                    )
                    session.add(state)
                deletion = session.get(AttemptDeletion, identity)
                if deletion is None:
                    session.add(
                        AttemptDeletion(
                            tenant_id=tenant_id,
                            cluster_id=cluster_id,
                            attempt_id=attempt_id,
                            deletion_generation=state.generation,
                            state="held",
                            attempts=0,
                            lease_owner=None,
                            lease_generation=0,
                            lease_expires_at=None,
                            deleted_segment_objects=0,
                            retained_shared_objects=0,
                            deleted_report_objects=0,
                            deleted_catalog_rows=0,
                            last_error="physical erasure blocked by retention hold",
                            requested_at=now,
                            completed_at=None,
                        )
                    )
                elif deletion.state != "completed":
                    deletion.state = "held"
                    deletion.lease_owner = None
                    deletion.lease_expires_at = None
                    deletion.last_error = "physical erasure blocked by retention hold"
                    deletion.completed_at = None
            elif state is None:
                state = AttemptGeneration(
                    tenant_id=tenant_id,
                    cluster_id=cluster_id,
                    attempt_id=attempt_id,
                    generation=1,
                    deleted_at=utc_now(),
                )
                session.add(state)
            elif state.deleted_at is None:
                state.generation += 1
                state.deleted_at = utc_now()
            if blocked_holds:
                generation = state.generation
            else:
                deletion = session.get(AttemptDeletion, identity)
                if deletion is None:
                    session.add(
                        AttemptDeletion(
                            tenant_id=tenant_id,
                            cluster_id=cluster_id,
                            attempt_id=attempt_id,
                            deletion_generation=state.generation,
                            state="pending",
                            attempts=0,
                            lease_owner=None,
                            lease_generation=0,
                            lease_expires_at=None,
                            deleted_segment_objects=0,
                            retained_shared_objects=0,
                            deleted_report_objects=0,
                            deleted_catalog_rows=0,
                            last_error=None,
                            requested_at=state.deleted_at,
                            completed_at=None,
                        )
                    )
                elif deletion.deletion_generation != state.generation:
                    deletion.deletion_generation = state.generation
                    deletion.state = "pending"
                    deletion.attempts = 0
                    deletion.lease_owner = None
                    deletion.lease_expires_at = None
                    deletion.last_error = None
                    deletion.requested_at = state.deleted_at
                    deletion.completed_at = None
                generation = state.generation
        if blocked_holds:
            raise DeletionHeldError(blocked_holds)
        return generation
