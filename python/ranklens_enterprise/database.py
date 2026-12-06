"""Transactional catalog for admission receipts and asynchronous work."""

from __future__ import annotations

import hashlib
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from alembic.runtime.migration import MigrationContext
from alembic.script import ScriptDirectory
from sqlalchemy import BigInteger, DateTime, Index, Integer, String, Text, UniqueConstraint, create_engine, inspect, text
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column, sessionmaker


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


class Base(DeclarativeBase):
    pass


class MachineCredentialRevocation(Base):
    """Permanent tenant-scoped revocation of one configured machine identity."""

    __tablename__ = "machine_credential_revocations"
    __table_args__ = (
        Index(
            "ix_machine_credential_revocation_history",
            "tenant_id",
            "revoked_at",
            "credential_id",
        ),
    )

    tenant_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    credential_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    reason: Mapped[str] = mapped_column(String(512), nullable=False)
    revoked_by_credential_id: Mapped[str] = mapped_column(String(128), nullable=False)
    revoked_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class AttemptGeneration(Base):
    __tablename__ = "attempt_generations"

    tenant_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    cluster_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    attempt_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    generation: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    deleted_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)


class AttemptHold(Base):
    """Administrative retention hold that takes precedence over physical erasure."""

    __tablename__ = "attempt_holds"
    __table_args__ = (
        Index(
            "ix_attempt_hold_active",
            "tenant_id",
            "cluster_id",
            "attempt_id",
            "state",
        ),
    )

    hold_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(128), nullable=False)
    cluster_id: Mapped[str] = mapped_column(String(128), nullable=False)
    attempt_id: Mapped[str] = mapped_column(String(128), nullable=False)
    reason: Mapped[str] = mapped_column(String(512), nullable=False)
    placed_by_credential_id: Mapped[str] = mapped_column(
        String(128), nullable=False, default="internal"
    )
    released_by_credential_id: Mapped[Optional[str]] = mapped_column(
        String(128), nullable=True
    )
    state: Mapped[str] = mapped_column(String(24), nullable=False)
    placed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    released_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )


class AttemptDeletion(Base):
    """Durable, generation-fenced physical erasure request and audit result."""

    __tablename__ = "attempt_deletions"
    __table_args__ = (
        Index("ix_attempt_deletion_pending", "state", "requested_at"),
    )

    tenant_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    cluster_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    attempt_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    deletion_generation: Mapped[int] = mapped_column(BigInteger, nullable=False)
    state: Mapped[str] = mapped_column(String(24), nullable=False)
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    lease_owner: Mapped[Optional[str]] = mapped_column(String(128), nullable=True)
    lease_generation: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    lease_expires_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    deleted_segment_objects: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    retained_shared_objects: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    deleted_report_objects: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    deleted_catalog_rows: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    last_error: Mapped[Optional[str]] = mapped_column(String(512), nullable=True)
    requested_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    completed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)


class RestoreTombstoneImport(Base):
    """Immutable audit of one authenticated deletion-tombstone restore page."""

    __tablename__ = "restore_tombstone_imports"
    __table_args__ = (
        Index("ix_restore_tombstone_import_history", "imported_at", "bundle_sha256"),
    )

    bundle_sha256: Mapped[str] = mapped_column(String(64), primary_key=True)
    source_created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    entry_count: Mapped[int] = mapped_column(Integer, nullable=False)
    applied_count: Mapped[int] = mapped_column(Integer, nullable=False)
    stale_count: Mapped[int] = mapped_column(Integer, nullable=False)
    imported_by: Mapped[str] = mapped_column(String(128), nullable=False)
    imported_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class AttemptRecord(Base):
    """Durable telemetry identity with independently reconciled scheduler state."""

    __tablename__ = "attempt_records"
    __table_args__ = (
        UniqueConstraint(
            "tenant_id", "cluster_id", "scheduler_source_identity",
            name="uq_attempt_record_scheduler_identity",
        ),
        Index(
            "ix_attempt_record_list",
            "tenant_id", "cluster_id", "attempt_id",
        ),
        Index(
            "ix_attempt_record_scheduler",
            "tenant_id", "cluster_id", "scheduler_source_identity",
        ),
        Index(
            "ix_attempt_record_retention",
            "retention_expires_at", "tenant_id", "cluster_id", "attempt_id",
        ),
    )

    tenant_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    cluster_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    attempt_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    workflow_execution_id: Mapped[Optional[str]] = mapped_column(String(128), nullable=True)
    logical_case_id: Mapped[Optional[str]] = mapped_column(String(128), nullable=True)
    scheduler_source_identity: Mapped[Optional[str]] = mapped_column(String(256), nullable=True)
    scheduler_state: Mapped[str] = mapped_column(String(32), nullable=False, default="unknown")
    scheduler_observed_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    first_admitted_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    last_admitted_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    retention_expires_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    retention_policy_version: Mapped[Optional[int]] = mapped_column(
        BigInteger, nullable=True
    )
    segment_count: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    record_count: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)


class RetentionPolicyRevision(Base):
    """Append-only cluster retention policy used for new attempt admissions."""

    __tablename__ = "retention_policy_revisions"
    __table_args__ = (
        Index(
            "ix_retention_policy_latest",
            "tenant_id",
            "cluster_id",
            "version",
        ),
        Index(
            "ix_retention_policy_effective",
            "tenant_id",
            "cluster_id",
            "logical_case_id",
            "effective_at",
            "version",
        ),
    )

    tenant_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    cluster_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    version: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    logical_case_id: Mapped[Optional[str]] = mapped_column(String(128), nullable=True)
    retention_seconds: Mapped[int] = mapped_column(BigInteger, nullable=False)
    created_by_credential_id: Mapped[str] = mapped_column(String(128), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    effective_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class RetentionPolicyCancellation(Base):
    """Immutable audit record cancelling one not-yet-effective policy revision."""

    __tablename__ = "retention_policy_cancellations"
    __table_args__ = (
        Index(
            "ix_retention_policy_cancellation_history",
            "tenant_id",
            "cluster_id",
            "cancelled_at",
        ),
    )

    tenant_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    cluster_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    policy_version: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    reason: Mapped[str] = mapped_column(String(512), nullable=False)
    cancelled_by_credential_id: Mapped[str] = mapped_column(String(128), nullable=False)
    cancelled_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class RetentionPolicyBackfill(Base):
    """Audited application of one policy revision to a reviewed attempt set."""

    __tablename__ = "retention_policy_backfills"
    __table_args__ = (
        Index(
            "ix_retention_policy_backfill_history",
            "tenant_id",
            "cluster_id",
            "requested_at",
        ),
    )

    backfill_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(128), nullable=False)
    cluster_id: Mapped[str] = mapped_column(String(128), nullable=False)
    policy_version: Mapped[int] = mapped_column(BigInteger, nullable=False)
    source_policy_version: Mapped[Optional[int]] = mapped_column(
        BigInteger, nullable=True
    )
    reason: Mapped[Optional[str]] = mapped_column(String(512), nullable=True)
    candidate_digest: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    eligible_attempts: Mapped[int] = mapped_column(BigInteger, nullable=False)
    due_attempts: Mapped[int] = mapped_column(BigInteger, nullable=False)
    updated_attempts: Mapped[int] = mapped_column(BigInteger, nullable=False)
    requested_by_credential_id: Mapped[str] = mapped_column(String(128), nullable=False)
    requested_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class RetentionPolicyBackfillItem(Base):
    """Immutable before/after evidence for one reviewed retention migration."""

    __tablename__ = "retention_policy_backfill_items"
    __table_args__ = (
        Index(
            "ix_retention_policy_backfill_item_scope",
            "tenant_id",
            "cluster_id",
            "attempt_id",
        ),
    )

    backfill_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    attempt_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(128), nullable=False)
    cluster_id: Mapped[str] = mapped_column(String(128), nullable=False)
    previous_policy_version: Mapped[Optional[int]] = mapped_column(
        BigInteger, nullable=True
    )
    previous_expires_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    new_policy_version: Mapped[int] = mapped_column(BigInteger, nullable=False)
    new_expires_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )


class AdmissionReservation(Base):
    __tablename__ = "admission_reservations"
    __table_args__ = (
        UniqueConstraint(
            "tenant_id", "cluster_id", "producer_id", "transport_epoch", "stream_id",
            "first_sequence", "last_sequence", name="uq_reservation_stream_range",
        ),
        Index(
            "ix_reservation_stream_lookup", "tenant_id", "cluster_id", "producer_id",
            "transport_epoch", "stream_id", "first_sequence", "last_sequence",
        ),
        Index("ix_reservation_expiry", "state", "created_at", "reservation_id"),
    )

    reservation_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(128), nullable=False)
    cluster_id: Mapped[str] = mapped_column(String(128), nullable=False)
    attempt_id: Mapped[str] = mapped_column(String(128), nullable=False)
    credential_id: Mapped[str] = mapped_column(String(128), nullable=False, default="internal")
    producer_id: Mapped[str] = mapped_column(String(128), nullable=False)
    transport_epoch: Mapped[str] = mapped_column(String(128), nullable=False)
    stream_id: Mapped[str] = mapped_column(String(128), nullable=False)
    first_sequence: Mapped[int] = mapped_column(BigInteger, nullable=False)
    last_sequence: Mapped[int] = mapped_column(BigInteger, nullable=False)
    payload_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    object_key: Mapped[str] = mapped_column(String(512), nullable=False)
    deletion_generation: Mapped[int] = mapped_column(BigInteger, nullable=False)
    state: Mapped[str] = mapped_column(String(24), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class ObjectGcCandidate(Base):
    __tablename__ = "object_gc_candidates"
    __table_args__ = (
        UniqueConstraint("object_key", name="uq_object_gc_candidate_key"),
        Index("ix_object_gc_due", "state", "not_before", "candidate_id"),
    )

    candidate_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    object_key: Mapped[str] = mapped_column(String(512), nullable=False)
    payload_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    state: Mapped[str] = mapped_column(String(24), nullable=False)
    not_before: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    last_error: Mapped[Optional[str]] = mapped_column(String(512), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    completed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)


class IntegrityIncident(Base):
    """Durable, tenant-scoped evidence of a protected artifact failure."""

    __tablename__ = "integrity_incidents"
    __table_args__ = (
        UniqueConstraint(
            "candidate_id", "tenant_id", "cluster_id", "category",
            name="uq_integrity_incident_identity",
        ),
        Index(
            "ix_integrity_incident_queue",
            "tenant_id", "cluster_id", "state", "last_detected_at",
        ),
    )

    incident_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    candidate_id: Mapped[str] = mapped_column(String(36), nullable=False)
    tenant_id: Mapped[str] = mapped_column(String(128), nullable=False)
    cluster_id: Mapped[str] = mapped_column(String(128), nullable=False)
    attempt_id: Mapped[Optional[str]] = mapped_column(String(128), nullable=True)
    object_key: Mapped[str] = mapped_column(String(512), nullable=False)
    payload_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    category: Mapped[str] = mapped_column(String(24), nullable=False)
    state: Mapped[str] = mapped_column(String(24), nullable=False)
    details: Mapped[str] = mapped_column(String(512), nullable=False)
    occurrences: Mapped[int] = mapped_column(BigInteger, nullable=False, default=1)
    first_detected_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    last_detected_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    resolved_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    resolved_by_credential_id: Mapped[Optional[str]] = mapped_column(String(128), nullable=True)
    resolution: Mapped[Optional[str]] = mapped_column(String(512), nullable=True)


class IntegrityIncidentResolution(Base):
    """Append-only evidence for an operator-verified incident resolution."""

    __tablename__ = "integrity_incident_resolutions"
    __table_args__ = (
        Index("ix_integrity_incident_resolution_history", "incident_id", "resolved_at"),
    )

    resolution_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    incident_id: Mapped[str] = mapped_column(String(36), nullable=False)
    tenant_id: Mapped[str] = mapped_column(String(128), nullable=False)
    cluster_id: Mapped[str] = mapped_column(String(128), nullable=False)
    resolved_by_credential_id: Mapped[str] = mapped_column(String(128), nullable=False)
    reason: Mapped[str] = mapped_column(String(512), nullable=False)
    resolved_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class IntegrityNotification(Base):
    """Durable delivery state for an immutable integrity-incident event."""

    __tablename__ = "integrity_notifications"
    __table_args__ = (
        UniqueConstraint(
            "incident_id", "occurrence", "event_type",
            name="uq_integrity_notification_event",
        ),
        Index("ix_integrity_notification_due", "state", "next_attempt_at", "notification_id"),
        Index("ix_integrity_notification_scope", "tenant_id", "cluster_id", "created_at"),
    )

    notification_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    incident_id: Mapped[str] = mapped_column(String(36), nullable=False)
    tenant_id: Mapped[str] = mapped_column(String(128), nullable=False)
    cluster_id: Mapped[str] = mapped_column(String(128), nullable=False)
    occurrence: Mapped[int] = mapped_column(BigInteger, nullable=False)
    event_type: Mapped[str] = mapped_column(String(64), nullable=False)
    payload_json: Mapped[str] = mapped_column(Text, nullable=False)
    state: Mapped[str] = mapped_column(String(24), nullable=False)
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    next_attempt_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    lease_owner: Mapped[Optional[str]] = mapped_column(String(128), nullable=True)
    lease_generation: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    lease_expires_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    last_error: Mapped[Optional[str]] = mapped_column(String(512), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    delivered_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)


class IntegrityNotificationRedrive(Base):
    """Append-only operator audit for retrying a quarantined notification."""

    __tablename__ = "integrity_notification_redrives"
    __table_args__ = (
        Index("ix_integrity_notification_redrive_history", "notification_id", "requested_at"),
    )

    redrive_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    notification_id: Mapped[str] = mapped_column(String(36), nullable=False)
    tenant_id: Mapped[str] = mapped_column(String(128), nullable=False)
    cluster_id: Mapped[str] = mapped_column(String(128), nullable=False)
    requested_by_credential_id: Mapped[str] = mapped_column(String(128), nullable=False)
    reason: Mapped[str] = mapped_column(String(512), nullable=False)
    requested_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class SegmentManifest(Base):
    __tablename__ = "segment_manifests"
    __table_args__ = (
        UniqueConstraint(
            "tenant_id", "cluster_id", "producer_id", "transport_epoch", "stream_id",
            "first_sequence", "last_sequence", name="uq_manifest_stream_range",
        ),
        Index(
            "ix_manifest_stream_overlap", "tenant_id", "cluster_id", "producer_id",
            "transport_epoch", "stream_id", "first_sequence", "last_sequence",
        ),
        Index("ix_manifest_attempt", "tenant_id", "cluster_id", "attempt_id", "committed_at"),
    )

    receipt_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(128), nullable=False)
    cluster_id: Mapped[str] = mapped_column(String(128), nullable=False)
    attempt_id: Mapped[str] = mapped_column(String(128), nullable=False)
    credential_id: Mapped[str] = mapped_column(String(128), nullable=False, default="internal")
    producer_id: Mapped[str] = mapped_column(String(128), nullable=False)
    transport_epoch: Mapped[str] = mapped_column(String(128), nullable=False)
    stream_id: Mapped[str] = mapped_column(String(128), nullable=False)
    first_sequence: Mapped[int] = mapped_column(BigInteger, nullable=False)
    last_sequence: Mapped[int] = mapped_column(BigInteger, nullable=False)
    record_count: Mapped[int] = mapped_column(Integer, nullable=False)
    payload_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    object_key: Mapped[str] = mapped_column(String(512), nullable=False)
    deletion_generation: Mapped[int] = mapped_column(BigInteger, nullable=False)
    committed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class OutboxRecord(Base):
    __tablename__ = "outbox_records"
    __table_args__ = (Index("ix_outbox_pending", "state", "created_at"),)

    outbox_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(128), nullable=False)
    event_type: Mapped[str] = mapped_column(String(64), nullable=False)
    aggregate_id: Mapped[str] = mapped_column(String(128), nullable=False)
    payload_json: Mapped[str] = mapped_column(Text, nullable=False)
    state: Mapped[str] = mapped_column(String(24), nullable=False, default="pending")
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    lease_owner: Mapped[Optional[str]] = mapped_column(String(128), nullable=True)
    lease_generation: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    lease_expires_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    last_error: Mapped[Optional[str]] = mapped_column(String(512), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class NormalizedSegment(Base):
    __tablename__ = "normalized_segments"
    __table_args__ = (Index("ix_normalized_attempt", "tenant_id", "attempt_id"),)

    receipt_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(128), nullable=False)
    attempt_id: Mapped[str] = mapped_column(String(128), nullable=False)
    record_count: Mapped[int] = mapped_column(Integer, nullable=False)
    payload_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    normalizer_version: Mapped[str] = mapped_column(String(32), nullable=False)
    normalized_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class ReportRevision(Base):
    __tablename__ = "report_revisions"
    __table_args__ = (
        UniqueConstraint(
            "tenant_id", "cluster_id", "attempt_id", "deletion_generation", "revision_number",
            name="uq_report_revision_number",
        ),
        UniqueConstraint(
            "tenant_id", "cluster_id", "attempt_id", "deletion_generation", "input_fingerprint",
            name="uq_report_revision_input",
        ),
        Index(
            "ix_report_revision_attempt",
            "tenant_id", "cluster_id", "attempt_id", "deletion_generation", "revision_number",
        ),
    )

    revision_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(128), nullable=False)
    cluster_id: Mapped[str] = mapped_column(String(128), nullable=False)
    attempt_id: Mapped[str] = mapped_column(String(128), nullable=False)
    deletion_generation: Mapped[int] = mapped_column(BigInteger, nullable=False)
    revision_number: Mapped[int] = mapped_column(BigInteger, nullable=False)
    input_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    segment_count: Mapped[int] = mapped_column(Integer, nullable=False)
    record_count: Mapped[int] = mapped_column(BigInteger, nullable=False)
    report_object_key: Mapped[str] = mapped_column(String(512), nullable=False)
    report_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    parquet_object_key: Mapped[Optional[str]] = mapped_column(String(512), nullable=True)
    parquet_sha256: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    parquet_schema_version: Mapped[Optional[str]] = mapped_column(String(32), nullable=True)
    parquet_row_count: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    builder_version: Mapped[str] = mapped_column(String(32), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class ReportHead(Base):
    __tablename__ = "report_heads"

    tenant_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    cluster_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    attempt_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    deletion_generation: Mapped[int] = mapped_column(BigInteger, nullable=False)
    revision_number: Mapped[int] = mapped_column(BigInteger, nullable=False)
    revision_id: Mapped[str] = mapped_column(String(36), nullable=False)
    input_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class EvidenceDownloadAudit(Base):
    """Immutable authorization evidence for a delivered report artifact."""

    __tablename__ = "evidence_download_audits"
    __table_args__ = (
        Index(
            "ix_evidence_download_audit_scope",
            "tenant_id",
            "cluster_id",
            "attempt_id",
            "downloaded_at",
        ),
    )

    download_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(128), nullable=False)
    cluster_id: Mapped[str] = mapped_column(String(128), nullable=False)
    attempt_id: Mapped[str] = mapped_column(String(128), nullable=False)
    revision_id: Mapped[str] = mapped_column(String(36), nullable=False)
    revision_number: Mapped[int] = mapped_column(BigInteger, nullable=False)
    artifact_kind: Mapped[str] = mapped_column(String(16), nullable=False)
    payload_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    payload_bytes: Mapped[int] = mapped_column(BigInteger, nullable=False)
    downloaded_by_credential_id: Mapped[str] = mapped_column(String(128), nullable=False)
    downloaded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class EvidenceExportGrant(Base):
    """One-time, revision-bound authorization for an evidence artifact export."""

    __tablename__ = "evidence_export_grants"
    __table_args__ = (
        Index(
            "ix_evidence_export_grant_scope",
            "tenant_id",
            "cluster_id",
            "attempt_id",
            "created_at",
        ),
        Index("ix_evidence_export_grant_expiry", "expires_at", "grant_id"),
    )

    grant_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(128), nullable=False)
    cluster_id: Mapped[str] = mapped_column(String(128), nullable=False)
    attempt_id: Mapped[str] = mapped_column(String(128), nullable=False)
    revision_id: Mapped[str] = mapped_column(String(36), nullable=False)
    revision_number: Mapped[int] = mapped_column(BigInteger, nullable=False)
    artifact_kind: Mapped[str] = mapped_column(String(16), nullable=False)
    reason: Mapped[str] = mapped_column(String(512), nullable=False)
    approved_by_credential_id: Mapped[str] = mapped_column(String(128), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    cancelled_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    cancelled_by_credential_id: Mapped[Optional[str]] = mapped_column(
        String(128), nullable=True
    )
    cancellation_reason: Mapped[Optional[str]] = mapped_column(
        String(512), nullable=True
    )
    consumed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    consumed_by_credential_id: Mapped[Optional[str]] = mapped_column(
        String(128), nullable=True
    )
    download_id: Mapped[Optional[str]] = mapped_column(String(36), nullable=True)


class SchedulerObservation(Base):
    __tablename__ = "scheduler_observations"
    __table_args__ = (
        UniqueConstraint(
            "tenant_id", "cluster_id", "source_identity", "observed_at",
            name="uq_scheduler_observation_seen",
        ),
        Index(
            "ix_scheduler_observation_attempt",
            "tenant_id", "cluster_id", "source_identity", "observed_at",
        ),
        Index(
            "ix_scheduler_observation_job",
            "tenant_id", "cluster_id", "job_id", "observed_at",
        ),
    )

    observation_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(128), nullable=False)
    cluster_id: Mapped[str] = mapped_column(String(128), nullable=False)
    adapter: Mapped[str] = mapped_column(String(64), nullable=False)
    adapter_version: Mapped[str] = mapped_column(String(64), nullable=False)
    source_identity: Mapped[str] = mapped_column(String(256), nullable=False)
    job_id: Mapped[str] = mapped_column(String(128), nullable=False)
    array_job_id: Mapped[Optional[str]] = mapped_column(String(128), nullable=True)
    array_task_id: Mapped[Optional[str]] = mapped_column(String(128), nullable=True)
    step_id: Mapped[Optional[str]] = mapped_column(String(128), nullable=True)
    restart_count: Mapped[int] = mapped_column(Integer, nullable=False)
    state: Mapped[str] = mapped_column(String(32), nullable=False)
    state_reason: Mapped[Optional[str]] = mapped_column(String(256), nullable=True)
    submitted_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    started_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    ended_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    allocated_nodes: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    allocated_cpus: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    account: Mapped[Optional[str]] = mapped_column(String(128), nullable=True)
    partition: Mapped[Optional[str]] = mapped_column(String(128), nullable=True)
    user_ref: Mapped[Optional[str]] = mapped_column(String(128), nullable=True)
    observed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    raw_json: Mapped[str] = mapped_column(Text, nullable=False)
    first_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class SchedulerPollCursor(Base):
    """Durable ownership and progress for one tenant/cluster poll stream."""

    __tablename__ = "scheduler_poll_cursors"
    __table_args__ = (Index("ix_scheduler_poll_due", "next_poll_at", "tenant_id", "cluster_id"),)

    tenant_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    cluster_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    adapter: Mapped[str] = mapped_column(String(64), nullable=False)
    cursor_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    next_poll_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    lease_owner: Mapped[Optional[str]] = mapped_column(String(128), nullable=True)
    lease_generation: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    lease_expires_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    consecutive_failures: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    last_success_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    last_error: Mapped[Optional[str]] = mapped_column(String(512), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


def build_engine(database_url: str):
    connect_args = {"check_same_thread": False} if database_url.startswith("sqlite") else {}
    return create_engine(database_url, pool_pre_ping=True, future=True, connect_args=connect_args)


def build_session_factory(engine) -> sessionmaker[Session]:
    return sessionmaker(bind=engine, expire_on_commit=False, class_=Session)


def initialize_schema(engine) -> None:
    """Create the development schema.

    Production deployments use reviewed Alembic migrations; this bootstrap is
    deliberately small so a new installation cannot run without tables.
    """

    Base.metadata.create_all(engine)


def assert_schema_ready(engine) -> None:
    """Require the packaged migration heads and the tables and columns we use."""

    scripts = ScriptDirectory(str(Path(__file__).with_name("migrations")))
    expected = set(scripts.get_heads())
    if not expected:
        raise RuntimeError("RankLens migration revisions are missing from the installation")

    with engine.connect() as connection:
        inspector = inspect(connection)
        available = set(inspector.get_table_names())
        required = {"alembic_version", *Base.metadata.tables.keys()}
        missing = required.difference(available)
        if missing:
            raise RuntimeError(
                "database migrations are not current; missing tables: "
                + ", ".join(sorted(missing))
            )

        applied = set(MigrationContext.configure(connection).get_current_heads())
        if applied != expected:
            raise RuntimeError(
                "database migrations are not current; expected revision(s) "
                + ", ".join(sorted(expected))
                + "; found "
                + (", ".join(sorted(applied)) or "none")
            )

        catalog_columns = inspector.get_multi_columns(filter_names=list(Base.metadata.tables))
        missing_columns = []
        for table in Base.metadata.sorted_tables:
            names = {column["name"] for column in catalog_columns.get((table.schema, table.name), ())}
            missing_columns.extend(
                f"{table.name}.{column.name}" for column in table.columns if column.name not in names
            )
        if missing_columns:
            raise RuntimeError(
                "database schema does not match the recorded revision; missing columns: "
                + ", ".join(sorted(missing_columns))
            )


def lock_stream(session: Session, identity: str) -> None:
    """Serialize overlap checks on PostgreSQL for one logical stream."""

    if session.bind is None or session.bind.dialect.name != "postgresql":
        return
    digest = hashlib.blake2b(identity.encode("utf-8"), digest_size=8).digest()
    signed_key = int.from_bytes(digest, byteorder="big", signed=True)
    session.execute(text("SELECT pg_advisory_xact_lock(:key)"), {"key": signed_key})
