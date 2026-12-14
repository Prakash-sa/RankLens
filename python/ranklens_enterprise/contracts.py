"""Versioned contracts for authenticated enterprise segment admission."""

from __future__ import annotations

from datetime import datetime
from typing import List, Literal, Optional
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, model_validator


Identifier = str


class NodeBudgetSnapshot(BaseModel):
    """Agent-reported collection measurements, separate from server policy."""

    model_config = ConfigDict(extra="forbid", strict=True)

    agent_memory_bytes: int = Field(ge=0, le=2**63 - 1)
    max_agent_memory_bytes: int = Field(ge=0, le=2**63 - 1)
    spool_free_bytes: int = Field(ge=0, le=2**63 - 1)
    min_spool_free_bytes: int = Field(ge=0, le=2**63 - 1)
    max_spool_bytes: int = Field(gt=0, le=2**63 - 1)


class SegmentUpload(BaseModel):
    """One immutable transport segment.

    Tenant scope is intentionally absent: the API derives it from the
    authenticated machine principal.
    """

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    envelope_major: Literal[2] = 2
    cluster_id: Identifier = Field(min_length=1, max_length=128, pattern=r"^[A-Za-z0-9_.:-]+$")
    attempt_id: Identifier = Field(min_length=1, max_length=128, pattern=r"^[A-Za-z0-9_.:-]+$")
    workflow_execution_id: Optional[Identifier] = Field(
        default=None, min_length=1, max_length=128, pattern=r"^[A-Za-z0-9_.:-]+$"
    )
    logical_case_id: Optional[Identifier] = Field(
        default=None, min_length=1, max_length=128, pattern=r"^[A-Za-z0-9_.:-]+$"
    )
    scheduler_source_identity: Optional[Identifier] = Field(
        default=None, min_length=1, max_length=256, pattern=r"^[A-Za-z0-9_.:=,-]+$"
    )
    producer_id: Identifier = Field(min_length=1, max_length=128, pattern=r"^[A-Za-z0-9_.:-]+$")
    transport_epoch: Identifier = Field(
        min_length=1, max_length=128, pattern=r"^[A-Za-z0-9_.:-]+$"
    )
    stream_id: Identifier = Field(min_length=1, max_length=128, pattern=r"^[A-Za-z0-9_.:-]+$")
    first_sequence: int = Field(ge=0, le=2**63 - 1)
    last_sequence: int = Field(ge=0, le=2**63 - 1)
    record_count: int = Field(ge=1, le=10_000_000)
    deletion_generation: int = Field(ge=0, le=2**63 - 1)
    compression: Literal["identity", "gzip"] = "identity"
    content_type: Literal["application/x-ndjson"] = "application/x-ndjson"
    expanded_size_bytes: int = Field(ge=1, le=8 * 1024 * 1024)
    payload_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    payload_base64: str = Field(min_length=4, max_length=12 * 1024 * 1024)
    node_budget: Optional[NodeBudgetSnapshot] = None

    @model_validator(mode="after")
    def validate_range(self) -> "SegmentUpload":
        if self.last_sequence < self.first_sequence:
            raise ValueError("last_sequence must be greater than or equal to first_sequence")
        if self.record_count > self.last_sequence - self.first_sequence + 1:
            raise ValueError("record_count cannot exceed the declared sequence range")
        return self


class DurableReceipt(BaseModel):
    model_config = ConfigDict(extra="forbid")

    receipt_id: str
    status: Literal["DURABLE"] = "DURABLE"
    replayed: bool = False
    object_key: str
    payload_sha256: str
    committed_at: datetime


class ReceiptView(DurableReceipt):
    tenant_id: str
    cluster_id: str
    attempt_id: str
    admitted_by_credential_id: str
    producer_id: str
    transport_epoch: str
    stream_id: str
    first_sequence: int
    last_sequence: int


class MachineCredentialRevocationRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    reason: str = Field(min_length=1, max_length=512)


class MachineCredentialRevocationView(BaseModel):
    model_config = ConfigDict(extra="forbid")

    tenant_id: str
    credential_id: str
    reason: str
    revoked_by_credential_id: str
    revoked_at: datetime


class SchedulerObservationView(BaseModel):
    model_config = ConfigDict(extra="forbid")

    observation_id: str
    tenant_id: str
    cluster_id: str
    adapter: str
    adapter_version: str
    source_identity: str
    job_id: str
    array_job_id: Optional[str] = None
    array_task_id: Optional[str] = None
    step_id: Optional[str] = None
    restart_count: int
    state: str
    state_reason: Optional[str] = None
    submitted_at: Optional[datetime] = None
    started_at: Optional[datetime] = None
    ended_at: Optional[datetime] = None
    allocated_nodes: Optional[int] = None
    allocated_cpus: Optional[int] = None
    account: Optional[str] = None
    partition: Optional[str] = None
    user_ref: Optional[str] = None
    observed_at: datetime
    first_seen_at: datetime


class AllocationIntervalView(BaseModel):
    model_config = ConfigDict(extra="forbid")

    started_at: datetime
    ended_at: Optional[datetime] = None
    allocated_nodes: Optional[int] = None
    allocated_cpus: Optional[int] = None
    partition: Optional[str] = None


class AllocationTimelineView(BaseModel):
    model_config = ConfigDict(extra="forbid")

    source_identity: str
    job_id: str
    latest_state: str
    latest_observed_at: datetime
    coverage_status: Literal["observed", "unknown"]
    coverage_reasons: List[str]
    intervals: List[AllocationIntervalView]


class ReportRevisionView(BaseModel):
    model_config = ConfigDict(extra="forbid")

    revision_id: str
    tenant_id: str
    cluster_id: str
    attempt_id: str
    deletion_generation: int
    revision_number: int
    input_fingerprint: str
    segment_count: int
    record_count: int
    report_sha256: str
    parquet_sha256: Optional[str] = None
    parquet_schema_version: Optional[str] = None
    parquet_row_count: Optional[int] = None
    parquet_available: bool
    builder_version: str
    created_at: datetime
    current: bool
    download_available: bool = False
    download_requires_grant: bool = True


class EvidenceDownloadAuditView(BaseModel):
    model_config = ConfigDict(extra="forbid")

    download_id: str
    tenant_id: str
    cluster_id: str
    attempt_id: str
    revision_id: str
    revision_number: int
    artifact_kind: Literal["report", "parquet"]
    payload_sha256: str
    payload_bytes: int
    downloaded_by_credential_id: str
    downloaded_at: datetime


class EvidenceExportGrantCreate(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    artifact_kind: Literal["report", "parquet"] = "report"
    expires_in_seconds: int = Field(ge=60, le=86400)
    reason: str = Field(min_length=1, max_length=512)


class EvidenceExportGrantCancellation(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    reason: str = Field(min_length=1, max_length=512)


class EvidenceExportGrantView(BaseModel):
    model_config = ConfigDict(extra="forbid")

    grant_id: str
    tenant_id: str
    cluster_id: str
    attempt_id: str
    revision_id: str
    revision_number: int
    artifact_kind: Literal["report", "parquet"]
    reason: str
    approved_by_credential_id: str
    created_at: datetime
    expires_at: datetime
    state: Literal["active", "expired", "cancelled", "consumed"]
    cancelled_at: Optional[datetime] = None
    cancelled_by_credential_id: Optional[str] = None
    cancellation_reason: Optional[str] = None
    consumed_at: Optional[datetime] = None
    consumed_by_credential_id: Optional[str] = None
    download_id: Optional[str] = None


class RankAggregateView(BaseModel):
    model_config = ConfigDict(extra="forbid")

    revision_id: str
    revision_number: int
    attempt_id: str
    parquet_schema_version: Literal["normalized-record-v2"]
    source_row_count: int
    projected_summary_records: int
    rank_count: int
    expected_world_size: Optional[int] = None
    finalized_rank_count: int
    runtime_min_ns: Optional[int] = None
    runtime_median_ns: Optional[float] = None
    runtime_max_ns: Optional[int] = None
    mpi_time_total_ns: int
    mpi_calls_total: int
    request_completions_total: int
    failed_calls_total: int
    coverage_status: Literal["complete", "partial"]
    coverage_reasons: List[str]


class AttemptView(BaseModel):
    model_config = ConfigDict(extra="forbid")

    tenant_id: str
    cluster_id: str
    attempt_id: str
    workflow_execution_id: Optional[str] = None
    logical_case_id: Optional[str] = None
    scheduler_source_identity: Optional[str] = None
    scheduler_state: str
    scheduler_observed_at: Optional[datetime] = None
    telemetry_status: Literal["available", "deleted"]
    retention_status: Literal["none", "held"]
    active_retention_holds: int
    retention_expires_at: Optional[datetime] = None
    retention_policy_version: Optional[int] = None
    first_admitted_at: datetime
    last_admitted_at: datetime
    segment_count: int
    record_count: int
    latest_report_revision: Optional[int] = None


class AttemptPage(BaseModel):
    model_config = ConfigDict(extra="forbid")

    items: List[AttemptView]
    next_cursor: Optional[str] = None


class RetentionHoldCreate(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    hold_id: UUID
    reason: str = Field(min_length=1, max_length=512)


class RetentionHoldView(BaseModel):
    model_config = ConfigDict(extra="forbid")

    hold_id: UUID
    tenant_id: str
    cluster_id: str
    attempt_id: str
    reason: str
    state: Literal["active", "released"]
    placed_by_credential_id: str
    released_by_credential_id: Optional[str] = None
    placed_at: datetime
    released_at: Optional[datetime] = None


class RetentionPolicyUpdate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    retention_seconds: int = Field(ge=0, le=315360000)
    effective_at: Optional[datetime] = None
    logical_case_id: Optional[Identifier] = Field(
        default=None, min_length=1, max_length=128, pattern=r"^[A-Za-z0-9_.:-]+$"
    )

    @model_validator(mode="after")
    def validate_retention_seconds(self) -> "RetentionPolicyUpdate":
        if self.retention_seconds != 0 and self.retention_seconds < 3600:
            raise ValueError("retention_seconds must be 0 or at least 3600")
        return self


class RetentionPolicyView(BaseModel):
    model_config = ConfigDict(extra="forbid")

    tenant_id: str
    cluster_id: str
    version: int
    logical_case_id: Optional[str] = None
    retention_seconds: int
    automatic_expiry_enabled: bool
    created_by_credential_id: str
    created_at: datetime
    effective_at: datetime
    activation_status: Literal["scheduled", "active", "superseded", "cancelled"]
    cancellation_reason: Optional[str] = None
    cancelled_by_credential_id: Optional[str] = None
    cancelled_at: Optional[datetime] = None


class RetentionPolicyCancellationRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    reason: str = Field(min_length=1, max_length=512)


class RetentionPolicyBackfillRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    policy_version: int = Field(ge=1, le=2**63 - 1)
    source_policy_version: Optional[int] = Field(default=None, ge=1, le=2**63 - 1)
    reason: Optional[str] = Field(default=None, min_length=1, max_length=512)
    max_attempts: int = Field(default=1000, ge=1, le=1000)
    apply: bool = False
    expected_eligible_attempts: Optional[int] = Field(default=None, ge=0, le=1000)
    expected_due_attempts: Optional[int] = Field(default=None, ge=0, le=1000)
    expected_candidate_digest: Optional[str] = Field(
        default=None, pattern=r"^[0-9a-f]{64}$"
    )

    @model_validator(mode="after")
    def validate_apply_confirmation(self) -> "RetentionPolicyBackfillRequest":
        if self.source_policy_version == self.policy_version:
            raise ValueError("source and target policy revisions must differ")
        if (self.source_policy_version is None) != (self.reason is None):
            raise ValueError(
                "versioned migration requires both source_policy_version and reason"
            )
        expected = (
            self.expected_eligible_attempts,
            self.expected_due_attempts,
            self.expected_candidate_digest,
        )
        if self.apply and any(value is None for value in expected):
            raise ValueError("apply requires counts and candidate digest from a preview")
        if not self.apply and any(value is not None for value in expected):
            raise ValueError("preview requests cannot include expected attempt counts")
        return self


class RetentionPolicyBackfillView(BaseModel):
    model_config = ConfigDict(extra="forbid")

    mode: Literal["preview", "applied"]
    backfill_id: Optional[UUID] = None
    tenant_id: str
    cluster_id: str
    policy_version: int
    source_policy_version: Optional[int] = None
    reason: Optional[str] = None
    logical_case_id: Optional[str] = None
    candidate_digest: str
    eligible_attempts: int
    due_attempts: int
    updated_attempts: int
    requested_by_credential_id: Optional[str] = None
    requested_at: Optional[datetime] = None


class HealthStatus(BaseModel):
    status: Literal["ok"] = "ok"
    service: Literal["ranklens-enterprise-api"] = "ranklens-enterprise-api"
    envelope_major: Literal[2] = 2


class IntegrityIncidentResolutionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    reason: str = Field(min_length=1, max_length=512)


class IntegrityIncidentView(BaseModel):
    model_config = ConfigDict(extra="forbid")

    incident_id: UUID
    candidate_id: UUID
    tenant_id: str
    cluster_id: str
    attempt_id: Optional[str] = None
    object_key: str
    payload_sha256: str
    category: Literal["missing", "corrupt"]
    state: Literal["open", "resolved"]
    details: str
    occurrences: int
    first_detected_at: datetime
    last_detected_at: datetime
    resolved_at: Optional[datetime] = None
    resolved_by_credential_id: Optional[str] = None
    resolution: Optional[str] = None


class IntegrityNotificationRedriveRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    reason: str = Field(min_length=1, max_length=512)


class IntegrityNotificationView(BaseModel):
    model_config = ConfigDict(extra="forbid")

    notification_id: UUID
    incident_id: UUID
    tenant_id: str
    cluster_id: str
    occurrence: int
    event_type: Literal["integrity.incident.detected", "integrity.incident.resolved"]
    state: Literal["pending", "processing", "delivered", "failed"]
    attempts: int
    next_attempt_at: datetime
    last_error: Optional[str] = None
    created_at: datetime
    delivered_at: Optional[datetime] = None


class IntegrityNotificationSummary(BaseModel):
    model_config = ConfigDict(extra="forbid")

    tenant_id: str
    cluster_id: str
    status: Literal["idle", "healthy", "degraded", "failed"]
    total_count: int
    pending_count: int
    processing_count: int
    delivered_count: int
    failed_count: int
    max_attempts: int
    oldest_outstanding_at: Optional[datetime] = None
    oldest_outstanding_age_seconds: Optional[int] = None
    last_delivered_at: Optional[datetime] = None
    observed_at: datetime


class ErrorDetail(BaseModel):
    code: str
    message: str
    retriable: bool = False
    request_id: Optional[str] = None
