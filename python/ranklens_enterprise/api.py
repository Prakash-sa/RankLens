"""FastAPI adapter for RankLens enterprise ingestion."""

from __future__ import annotations

import argparse
import uuid
from contextlib import asynccontextmanager
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from typing import List, Optional

from fastapi import Depends, FastAPI, HTTPException, Path, Query, Request
from fastapi.responses import JSONResponse, Response
from sqlalchemy import case, func, select
from sqlalchemy import text

from ranklens import __version__

from .auth import MachineAuthenticator
from .analytics import RankAggregateError, aggregate_rank_summaries
from .contracts import (
    AllocationTimelineView,
    AttemptPage,
    AttemptView,
    DurableReceipt,
    EvidenceDownloadAuditView,
    EvidenceExportGrantCancellation,
    EvidenceExportGrantCreate,
    EvidenceExportGrantView,
    HealthStatus,
    IntegrityIncidentResolutionRequest,
    IntegrityIncidentView,
    IntegrityNotificationRedriveRequest,
    IntegrityNotificationSummary,
    IntegrityNotificationView,
    MachineCredentialRevocationRequest,
    MachineCredentialRevocationView,
    ReceiptView,
    RankAggregateView,
    ReportRevisionView,
    RetentionHoldCreate,
    RetentionHoldView,
    RetentionPolicyUpdate,
    RetentionPolicyCancellationRequest,
    RetentionPolicyBackfillRequest,
    RetentionPolicyBackfillView,
    RetentionPolicyView,
    SchedulerObservationView,
    SegmentUpload,
)
from .database import (
    AttemptGeneration,
    AttemptHold,
    AttemptRecord,
    EvidenceDownloadAudit,
    EvidenceExportGrant,
    MachineCredentialRevocation,
    IntegrityIncident,
    IntegrityNotification,
    ReportHead,
    ReportRevision,
    RetentionPolicyCancellation,
    RetentionPolicyRevision,
    SchedulerObservation,
    assert_schema_ready,
    build_engine,
    build_session_factory,
    initialize_schema,
    utc_now,
    lock_stream,
)
from .ingestion import AdmissionError, IngestionService
from .download_capacity import DownloadCapacity, DownloadCapacityCleanup
from .integrity import IntegrityIncidentService
from .notifications import IntegrityNotificationService
from .scheduler import derive_allocation_timeline
from .settings import MachinePrincipal, Settings
from .storage import LocalObjectStore, ObjectIntegrityError, ObjectSizeLimitError


def create_app(settings: Settings) -> FastAPI:
    engine = build_engine(settings.database_url)
    sessions = build_session_factory(engine)
    objects = LocalObjectStore(settings.object_root)
    service = IngestionService(
        sessions,
        objects,
        max_expanded_segment_bytes=settings.max_expanded_segment_bytes,
        default_retention_seconds=settings.default_retention_seconds,
    )
    authenticator = MachineAuthenticator(settings, sessions)
    integrity_service = IntegrityIncidentService(sessions, objects)
    integrity_notification_service = IntegrityNotificationService(sessions)

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        try:
            if settings.bootstrap_schema:
                initialize_schema(engine)
            else:
                assert_schema_ready(engine)
            yield
        finally:
            engine.dispose()

    app = FastAPI(
        title="RankLens Enterprise API",
        version=__version__,
        docs_url=None,
        redoc_url=None,
        lifespan=lifespan,
    )
    app.state.ingestion = service

    @app.middleware("http")
    async def request_context(request: Request, call_next):
        request_id = request.headers.get("x-request-id") or str(uuid.uuid4())
        request.state.request_id = request_id
        if request.url.path == "/v1/segments" and request.method == "POST":
            content_type = request.headers.get("content-type", "").split(";", 1)[0].strip().lower()
            if content_type != "application/json":
                return JSONResponse(
                    status_code=415,
                    content={
                        "code": "unsupported_content_type",
                        "message": "segment admission requires application/json",
                        "retriable": False,
                        "request_id": request_id,
                    },
                    headers={"x-request-id": request_id, "cache-control": "no-store"},
                )
            raw_length = request.headers.get("content-length")
            try:
                content_length = int(raw_length) if raw_length is not None else -1
            except ValueError:
                content_length = -1
            if content_length < 0 or content_length > 13 * 1024 * 1024:
                return JSONResponse(
                    status_code=413,
                    content={
                        "code": "request_size_rejected",
                        "message": "a valid bounded Content-Length is required",
                        "retriable": False,
                        "request_id": request_id,
                    },
                    headers={"x-request-id": request_id, "cache-control": "no-store"},
                )
        response = await call_next(request)
        response.headers["x-request-id"] = request_id
        response.headers["cache-control"] = "no-store"
        return response

    @app.exception_handler(AdmissionError)
    async def admission_error_handler(request: Request, error: AdmissionError):
        return JSONResponse(
            status_code=error.status_code,
            content={
                "code": error.code,
                "message": str(error),
                "retriable": error.retriable,
                "request_id": request.state.request_id,
            },
        )

    @app.get("/healthz", response_model=HealthStatus)
    def health() -> HealthStatus:
        with engine.connect() as connection:
            connection.execute(text("SELECT 1"))
        return HealthStatus()

    def machine_credential_revocation_view(
        revocation: MachineCredentialRevocation,
    ) -> MachineCredentialRevocationView:
        revoked_at = revocation.revoked_at
        if revoked_at.tzinfo is None:
            revoked_at = revoked_at.replace(tzinfo=timezone.utc)
        return MachineCredentialRevocationView(
            tenant_id=revocation.tenant_id,
            credential_id=revocation.credential_id,
            reason=revocation.reason,
            revoked_by_credential_id=revocation.revoked_by_credential_id,
            revoked_at=revoked_at,
        )

    def integrity_incident_view(incident: IntegrityIncident) -> IntegrityIncidentView:
        return IntegrityIncidentView.model_validate(
            {
                column.name: getattr(incident, column.name)
                for column in IntegrityIncident.__table__.columns
            }
        )

    def integrity_notification_view(
        notification: IntegrityNotification,
    ) -> IntegrityNotificationView:
        return IntegrityNotificationView.model_validate({
            "notification_id": notification.notification_id,
            "incident_id": notification.incident_id,
            "tenant_id": notification.tenant_id,
            "cluster_id": notification.cluster_id,
            "occurrence": notification.occurrence,
            "event_type": notification.event_type,
            "state": notification.state,
            "attempts": notification.attempts,
            "next_attempt_at": notification.next_attempt_at,
            "last_error": notification.last_error,
            "created_at": notification.created_at,
            "delivered_at": notification.delivered_at,
        })

    @app.get("/v1/integrity-incidents", response_model=List[IntegrityIncidentView])
    def integrity_incidents(
        cluster_id: str = Query(min_length=1, max_length=128),
        state: str = Query(default="open", pattern=r"^(open|resolved)$"),
        limit: int = Query(default=100, ge=1, le=500),
        principal: MachinePrincipal = Depends(
            authenticator.authenticate_integrity_admin
        ),
    ) -> List[IntegrityIncidentView]:
        if cluster_id not in principal.clusters:
            raise HTTPException(status_code=404, detail={"code": "cluster_not_found"})
        with sessions() as session:
            incidents = session.scalars(
                select(IntegrityIncident)
                .where(
                    IntegrityIncident.tenant_id == principal.tenant_id,
                    IntegrityIncident.cluster_id == cluster_id,
                    IntegrityIncident.state == state,
                )
                .order_by(
                    IntegrityIncident.last_detected_at.desc(),
                    IntegrityIncident.incident_id,
                )
                .limit(limit)
            )
            return [integrity_incident_view(incident) for incident in incidents]

    @app.post(
        "/v1/integrity-incidents/{incident_id}/resolution",
        response_model=IntegrityIncidentView,
    )
    def resolve_integrity_incident(
        request: IntegrityIncidentResolutionRequest,
        incident_id: uuid.UUID,
        cluster_id: str = Query(min_length=1, max_length=128),
        principal: MachinePrincipal = Depends(
            authenticator.authenticate_integrity_admin
        ),
    ) -> IntegrityIncidentView:
        if cluster_id not in principal.clusters:
            raise HTTPException(status_code=404, detail={"code": "cluster_not_found"})
        try:
            incident = integrity_service.resolve(
                principal.tenant_id,
                cluster_id,
                str(incident_id),
                actor=principal.credential_id,
                reason=request.reason,
            )
        except LookupError as error:
            raise HTTPException(
                status_code=404, detail={"code": "integrity_incident_not_found"}
            ) from error
        except ValueError as error:
            raise HTTPException(
                status_code=409,
                detail={"code": "integrity_incident_resolution_conflict", "message": str(error)},
            ) from error
        return integrity_incident_view(incident)

    @app.get(
        "/v1/integrity-notifications",
        response_model=List[IntegrityNotificationView],
    )
    def integrity_notifications(
        cluster_id: str = Query(min_length=1, max_length=128),
        state: str = Query(
            default="failed", pattern=r"^(pending|processing|delivered|failed)$"
        ),
        limit: int = Query(default=100, ge=1, le=500),
        principal: MachinePrincipal = Depends(
            authenticator.authenticate_integrity_admin
        ),
    ) -> List[IntegrityNotificationView]:
        if cluster_id not in principal.clusters:
            raise HTTPException(status_code=404, detail={"code": "cluster_not_found"})
        with sessions() as session:
            notifications = session.scalars(
                select(IntegrityNotification)
                .where(
                    IntegrityNotification.tenant_id == principal.tenant_id,
                    IntegrityNotification.cluster_id == cluster_id,
                    IntegrityNotification.state == state,
                )
                .order_by(
                    IntegrityNotification.created_at.desc(),
                    IntegrityNotification.notification_id,
                )
                .limit(limit)
            )
            return [
                integrity_notification_view(notification)
                for notification in notifications
            ]

    @app.get(
        "/v1/integrity-notifications/summary",
        response_model=IntegrityNotificationSummary,
    )
    def integrity_notification_summary(
        cluster_id: str = Query(min_length=1, max_length=128),
        principal: MachinePrincipal = Depends(
            authenticator.authenticate_integrity_admin
        ),
    ) -> IntegrityNotificationSummary:
        if cluster_id not in principal.clusters:
            raise HTTPException(status_code=404, detail={"code": "cluster_not_found"})
        with sessions() as session:
            row = session.execute(
                select(
                    func.count(IntegrityNotification.notification_id),
                    func.sum(case((IntegrityNotification.state == "pending", 1), else_=0)),
                    func.sum(case((IntegrityNotification.state == "processing", 1), else_=0)),
                    func.sum(case((IntegrityNotification.state == "delivered", 1), else_=0)),
                    func.sum(case((IntegrityNotification.state == "failed", 1), else_=0)),
                    func.max(IntegrityNotification.attempts),
                    func.min(case(
                        (
                            IntegrityNotification.state.in_(("pending", "processing", "failed")),
                            IntegrityNotification.created_at,
                        ),
                        else_=None,
                    )),
                    func.max(case(
                        (
                            IntegrityNotification.state == "delivered",
                            IntegrityNotification.delivered_at,
                        ),
                        else_=None,
                    )),
                ).where(
                    IntegrityNotification.tenant_id == principal.tenant_id,
                    IntegrityNotification.cluster_id == cluster_id,
                )
            ).one()
        total, pending, processing, delivered, failed, max_attempts, oldest, last = row
        total = int(total or 0)
        pending = int(pending or 0)
        processing = int(processing or 0)
        delivered = int(delivered or 0)
        failed = int(failed or 0)
        now = utc_now()
        if oldest is not None and oldest.tzinfo is None:
            oldest = oldest.replace(tzinfo=timezone.utc)
        if last is not None and last.tzinfo is None:
            last = last.replace(tzinfo=timezone.utc)
        if total == 0:
            status = "idle"
        elif failed:
            status = "failed"
        elif pending or processing:
            status = "degraded"
        else:
            status = "healthy"
        return IntegrityNotificationSummary(
            tenant_id=principal.tenant_id,
            cluster_id=cluster_id,
            status=status,
            total_count=total,
            pending_count=pending,
            processing_count=processing,
            delivered_count=delivered,
            failed_count=failed,
            max_attempts=int(max_attempts or 0),
            oldest_outstanding_at=oldest,
            oldest_outstanding_age_seconds=(
                max(0, int((now - oldest).total_seconds()))
                if oldest is not None else None
            ),
            last_delivered_at=last,
            observed_at=now,
        )

    @app.post(
        "/v1/integrity-notifications/{notification_id}/redrive",
        response_model=IntegrityNotificationView,
    )
    def redrive_integrity_notification(
        request: IntegrityNotificationRedriveRequest,
        notification_id: uuid.UUID,
        cluster_id: str = Query(min_length=1, max_length=128),
        principal: MachinePrincipal = Depends(
            authenticator.authenticate_integrity_admin
        ),
    ) -> IntegrityNotificationView:
        if cluster_id not in principal.clusters:
            raise HTTPException(status_code=404, detail={"code": "cluster_not_found"})
        try:
            notification = integrity_notification_service.redrive(
                principal.tenant_id,
                cluster_id,
                str(notification_id),
                actor=principal.credential_id,
                reason=request.reason,
            )
        except LookupError as error:
            raise HTTPException(
                status_code=404,
                detail={"code": "integrity_notification_not_found"},
            ) from error
        except ValueError as error:
            raise HTTPException(
                status_code=409,
                detail={
                    "code": "integrity_notification_redrive_conflict",
                    "message": str(error),
                },
            ) from error
        return integrity_notification_view(notification)

    @app.post(
        "/v1/machine-credentials/{credential_id}/revocation",
        response_model=MachineCredentialRevocationView,
        status_code=201,
    )
    def revoke_machine_credential(
        request: MachineCredentialRevocationRequest,
        credential_id: str = Path(
            min_length=1, max_length=128, pattern=r"^[A-Za-z0-9_.:-]+$"
        ),
        principal: MachinePrincipal = Depends(
            authenticator.authenticate_security_admin
        ),
    ) -> MachineCredentialRevocationView:
        try:
            revocation = authenticator.revoke_credential(
                principal, credential_id, request.reason
            )
        except LookupError as error:
            raise HTTPException(
                status_code=404,
                detail={"code": "machine_credential_not_found"},
            ) from error
        except ValueError as error:
            raise HTTPException(
                status_code=409,
                detail={
                    "code": "machine_credential_revocation_conflict",
                    "message": str(error),
                },
            ) from error
        return machine_credential_revocation_view(revocation)

    @app.get(
        "/v1/machine-credential-revocations",
        response_model=List[MachineCredentialRevocationView],
    )
    def list_machine_credential_revocations(
        limit: int = Query(default=50, ge=1, le=500),
        principal: MachinePrincipal = Depends(
            authenticator.authenticate_security_admin
        ),
    ) -> List[MachineCredentialRevocationView]:
        with sessions() as session:
            revocations = session.scalars(
                select(MachineCredentialRevocation)
                .where(MachineCredentialRevocation.tenant_id == principal.tenant_id)
                .order_by(
                    MachineCredentialRevocation.revoked_at.desc(),
                    MachineCredentialRevocation.credential_id,
                )
                .limit(limit)
            ).all()
            return [
                machine_credential_revocation_view(revocation)
                for revocation in revocations
            ]

    @app.post("/v1/segments", response_model=DurableReceipt, status_code=201)
    def admit_segment(
        segment: SegmentUpload,
        principal: MachinePrincipal = Depends(authenticator.authenticate_ingest),
    ) -> DurableReceipt:
        return service.admit(principal, segment)

    @app.get("/v1/receipts/{receipt_id}", response_model=ReceiptView)
    def receipt(
        receipt_id: str,
        principal: MachinePrincipal = Depends(authenticator.authenticate_ingest),
    ) -> ReceiptView:
        result = service.get_receipt(principal.tenant_id, receipt_id)
        if result is None or result.cluster_id not in principal.clusters:
            raise HTTPException(status_code=404, detail={"code": "receipt_not_found"})
        return result

    def attempt_view(
        record: AttemptRecord,
        generation: Optional[AttemptGeneration],
        head: Optional[ReportHead],
        active_hold_count: int,
    ) -> AttemptView:
        deleted = generation is not None and generation.deleted_at is not None
        current_revision = None
        if (
            not deleted
            and generation is not None
            and head is not None
            and head.deletion_generation == generation.generation
        ):
            current_revision = head.revision_number
        return AttemptView(
            tenant_id=record.tenant_id,
            cluster_id=record.cluster_id,
            attempt_id=record.attempt_id,
            workflow_execution_id=record.workflow_execution_id,
            logical_case_id=record.logical_case_id,
            scheduler_source_identity=record.scheduler_source_identity,
            scheduler_state=record.scheduler_state,
            scheduler_observed_at=record.scheduler_observed_at,
            telemetry_status="deleted" if deleted else "available",
            retention_status="held" if active_hold_count > 0 else "none",
            active_retention_holds=active_hold_count,
            retention_expires_at=record.retention_expires_at,
            retention_policy_version=record.retention_policy_version,
            first_admitted_at=record.first_admitted_at,
            last_admitted_at=record.last_admitted_at,
            segment_count=record.segment_count,
            record_count=record.record_count,
            latest_report_revision=current_revision,
        )

    def attempt_statement(tenant_id: str, cluster_id: str):
        active_holds = (
            select(
                AttemptHold.tenant_id.label("tenant_id"),
                AttemptHold.cluster_id.label("cluster_id"),
                AttemptHold.attempt_id.label("attempt_id"),
                func.count().label("active_hold_count"),
            )
            .where(AttemptHold.state == "active")
            .group_by(
                AttemptHold.tenant_id,
                AttemptHold.cluster_id,
                AttemptHold.attempt_id,
            )
            .subquery()
        )
        return (
            select(
                AttemptRecord,
                AttemptGeneration,
                ReportHead,
                func.coalesce(active_holds.c.active_hold_count, 0),
            )
            .outerjoin(
                AttemptGeneration,
                (AttemptGeneration.tenant_id == AttemptRecord.tenant_id)
                & (AttemptGeneration.cluster_id == AttemptRecord.cluster_id)
                & (AttemptGeneration.attempt_id == AttemptRecord.attempt_id),
            )
            .outerjoin(
                ReportHead,
                (ReportHead.tenant_id == AttemptRecord.tenant_id)
                & (ReportHead.cluster_id == AttemptRecord.cluster_id)
                & (ReportHead.attempt_id == AttemptRecord.attempt_id),
            )
            .outerjoin(
                active_holds,
                (active_holds.c.tenant_id == AttemptRecord.tenant_id)
                & (active_holds.c.cluster_id == AttemptRecord.cluster_id)
                & (active_holds.c.attempt_id == AttemptRecord.attempt_id),
            )
            .where(
                AttemptRecord.tenant_id == tenant_id,
                AttemptRecord.cluster_id == cluster_id,
            )
        )

    def retention_hold_view(hold: AttemptHold) -> RetentionHoldView:
        return RetentionHoldView(
            hold_id=hold.hold_id,
            tenant_id=hold.tenant_id,
            cluster_id=hold.cluster_id,
            attempt_id=hold.attempt_id,
            reason=hold.reason,
            state=hold.state,
            placed_by_credential_id=hold.placed_by_credential_id,
            released_by_credential_id=hold.released_by_credential_id,
            placed_at=hold.placed_at,
            released_at=hold.released_at,
        )

    def retention_hold_error(error: ValueError) -> HTTPException:
        message = str(error)
        if message in {"cannot hold an unknown attempt", "retention hold does not exist"}:
            return HTTPException(
                status_code=404, detail={"code": "retention_hold_target_not_found"}
            )
        return HTTPException(
            status_code=409,
            detail={"code": "retention_hold_conflict", "message": message},
        )

    def retention_policy_view(
        policy: RetentionPolicyRevision,
        *,
        active_version: Optional[int],
        now,
        cancellation: Optional[RetentionPolicyCancellation] = None,
    ) -> RetentionPolicyView:
        effective_now = now
        if policy.effective_at.tzinfo is None and now.tzinfo is not None:
            effective_now = now.replace(tzinfo=None)
        if cancellation is not None:
            activation_status = "cancelled"
        elif policy.effective_at > effective_now:
            activation_status = "scheduled"
        elif policy.version == active_version:
            activation_status = "active"
        else:
            activation_status = "superseded"
        return RetentionPolicyView(
            tenant_id=policy.tenant_id,
            cluster_id=policy.cluster_id,
            version=policy.version,
            logical_case_id=policy.logical_case_id,
            retention_seconds=policy.retention_seconds,
            automatic_expiry_enabled=policy.retention_seconds > 0,
            created_by_credential_id=policy.created_by_credential_id,
            created_at=policy.created_at,
            effective_at=policy.effective_at,
            activation_status=activation_status,
            cancellation_reason=(
                cancellation.reason if cancellation is not None else None
            ),
            cancelled_by_credential_id=(
                cancellation.cancelled_by_credential_id
                if cancellation is not None
                else None
            ),
            cancelled_at=(
                cancellation.cancelled_at if cancellation is not None else None
            ),
        )

    def active_retention_policy_versions(
        session, tenant_id: str, cluster_id: str, now
    ) -> dict[Optional[str], int]:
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
        rows = session.execute(
            select(
                RetentionPolicyRevision.logical_case_id,
                func.max(RetentionPolicyRevision.version),
            )
            .where(
                RetentionPolicyRevision.tenant_id == tenant_id,
                RetentionPolicyRevision.cluster_id == cluster_id,
                RetentionPolicyRevision.effective_at <= now,
                ~cancellation_exists,
            )
            .group_by(RetentionPolicyRevision.logical_case_id)
        ).all()
        return {logical_case_id: version for logical_case_id, version in rows}

    def retention_policy_cancellations(
        session,
        tenant_id: str,
        cluster_id: str,
        policy_versions: List[int],
    ) -> dict[int, RetentionPolicyCancellation]:
        if not policy_versions:
            return {}
        return {
            cancellation.policy_version: cancellation
            for cancellation in session.scalars(
                select(RetentionPolicyCancellation).where(
                    RetentionPolicyCancellation.tenant_id == tenant_id,
                    RetentionPolicyCancellation.cluster_id == cluster_id,
                    RetentionPolicyCancellation.policy_version.in_(policy_versions),
                )
            )
        }

    @app.put(
        "/v1/retention-policies/{cluster_id}",
        response_model=RetentionPolicyView,
        status_code=201,
    )
    def create_retention_policy(
        request: RetentionPolicyUpdate,
        cluster_id: str = Path(
            min_length=1, max_length=128, pattern=r"^[A-Za-z0-9_.:-]+$"
        ),
        principal: MachinePrincipal = Depends(
            authenticator.authenticate_retention_admin
        ),
    ) -> RetentionPolicyView:
        if cluster_id not in principal.clusters:
            raise HTTPException(status_code=404, detail={"code": "cluster_not_found"})
        try:
            service.create_retention_policy_revision(
                principal.tenant_id,
                cluster_id,
                request.retention_seconds,
                principal.credential_id,
                request.effective_at,
                request.logical_case_id,
            )
        except ValueError as error:
            raise HTTPException(
                status_code=422,
                detail={"code": "retention_policy_rejected", "message": str(error)},
            ) from error
        with sessions() as session:
            now = utc_now()
            policy = session.scalar(
                select(RetentionPolicyRevision)
                .where(
                    RetentionPolicyRevision.tenant_id == principal.tenant_id,
                    RetentionPolicyRevision.cluster_id == cluster_id,
                )
                .order_by(RetentionPolicyRevision.version.desc())
                .limit(1)
            )
            if policy is None:
                raise HTTPException(
                    status_code=503, detail={"code": "retention_policy_unavailable"}
                )
            active_versions = active_retention_policy_versions(
                session, principal.tenant_id, cluster_id, now
            )
            return retention_policy_view(
                policy,
                active_version=active_versions.get(policy.logical_case_id),
                now=now,
            )

    @app.get(
        "/v1/retention-policies/{cluster_id}",
        response_model=List[RetentionPolicyView],
    )
    def retention_policy_history(
        cluster_id: str = Path(
            min_length=1, max_length=128, pattern=r"^[A-Za-z0-9_.:-]+$"
        ),
        limit: int = Query(default=50, ge=1, le=500),
        principal: MachinePrincipal = Depends(
            authenticator.authenticate_retention_admin
        ),
    ) -> List[RetentionPolicyView]:
        if cluster_id not in principal.clusters:
            raise HTTPException(status_code=404, detail={"code": "cluster_not_found"})
        statement = (
            select(RetentionPolicyRevision)
            .where(
                RetentionPolicyRevision.tenant_id == principal.tenant_id,
                RetentionPolicyRevision.cluster_id == cluster_id,
            )
            .order_by(RetentionPolicyRevision.version.desc())
            .limit(limit)
        )
        with sessions() as session:
            now = utc_now()
            policies = list(session.scalars(statement).all())
            active_versions = active_retention_policy_versions(
                session, principal.tenant_id, cluster_id, now
            )
            cancellations = retention_policy_cancellations(
                session,
                principal.tenant_id,
                cluster_id,
                [policy.version for policy in policies],
            )
            return [
                retention_policy_view(
                    policy,
                    active_version=active_versions.get(policy.logical_case_id),
                    now=now,
                    cancellation=cancellations.get(policy.version),
                )
                for policy in policies
            ]

    @app.post(
        "/v1/retention-policies/{cluster_id}/{policy_version}/cancellation",
        response_model=RetentionPolicyView,
    )
    def cancel_retention_policy(
        request: RetentionPolicyCancellationRequest,
        cluster_id: str = Path(
            min_length=1, max_length=128, pattern=r"^[A-Za-z0-9_.:-]+$"
        ),
        policy_version: int = Path(ge=1, le=2**63 - 1),
        principal: MachinePrincipal = Depends(
            authenticator.authenticate_retention_admin
        ),
    ) -> RetentionPolicyView:
        if cluster_id not in principal.clusters:
            raise HTTPException(status_code=404, detail={"code": "cluster_not_found"})
        try:
            service.cancel_retention_policy_revision(
                principal.tenant_id,
                cluster_id,
                policy_version,
                request.reason,
                principal.credential_id,
            )
        except ValueError as error:
            message = str(error)
            if message == "retention policy revision does not exist":
                raise HTTPException(
                    status_code=404,
                    detail={"code": "retention_policy_revision_not_found"},
                ) from error
            raise HTTPException(
                status_code=409,
                detail={"code": "retention_policy_cancellation_conflict", "message": message},
            ) from error
        with sessions() as session:
            now = utc_now()
            policy = session.get(
                RetentionPolicyRevision,
                (principal.tenant_id, cluster_id, policy_version),
            )
            cancellation = session.get(
                RetentionPolicyCancellation,
                (principal.tenant_id, cluster_id, policy_version),
            )
            if policy is None or cancellation is None:
                raise HTTPException(
                    status_code=503,
                    detail={"code": "retention_policy_cancellation_unavailable"},
                )
            active_versions = active_retention_policy_versions(
                session, principal.tenant_id, cluster_id, now
            )
            return retention_policy_view(
                policy,
                active_version=active_versions.get(policy.logical_case_id),
                now=now,
                cancellation=cancellation,
            )

    @app.post(
        "/v1/retention-policies/{cluster_id}/backfills",
        response_model=RetentionPolicyBackfillView,
    )
    def backfill_retention_policy(
        request: RetentionPolicyBackfillRequest,
        cluster_id: str = Path(
            min_length=1, max_length=128, pattern=r"^[A-Za-z0-9_.:-]+$"
        ),
        principal: MachinePrincipal = Depends(
            authenticator.authenticate_retention_admin
        ),
    ) -> RetentionPolicyBackfillView:
        if cluster_id not in principal.clusters:
            raise HTTPException(status_code=404, detail={"code": "cluster_not_found"})
        try:
            if request.apply:
                assert request.expected_eligible_attempts is not None
                assert request.expected_due_attempts is not None
                assert request.expected_candidate_digest is not None
                decision = service.apply_retention_policy_backfill(
                    principal.tenant_id,
                    cluster_id,
                    request.policy_version,
                    request.max_attempts,
                    request.expected_eligible_attempts,
                    request.expected_due_attempts,
                    request.expected_candidate_digest,
                    principal.credential_id,
                    request.source_policy_version,
                    request.reason,
                )
                mode = "applied"
            else:
                decision = service.preview_retention_policy_backfill(
                    principal.tenant_id,
                    cluster_id,
                    request.policy_version,
                    request.max_attempts,
                    request.source_policy_version,
                    request.reason,
                )
                mode = "preview"
        except ValueError as error:
            message = str(error)
            if message == "retention policy revision does not exist":
                raise HTTPException(
                    status_code=404,
                    detail={"code": "retention_policy_revision_not_found"},
                ) from error
            if message == "source retention policy revision does not exist":
                raise HTTPException(
                    status_code=404,
                    detail={"code": "source_retention_policy_revision_not_found"},
                ) from error
            if message in {
                "retention policy backfill preview is stale; preview again",
                "eligible attempts exceed max_attempts; increase the explicit bound",
                "retention policy revision is not yet effective",
                "retention policy revision is cancelled",
            }:
                raise HTTPException(
                    status_code=409,
                    detail={"code": "retention_policy_backfill_conflict", "message": message},
                ) from error
            raise HTTPException(
                status_code=422,
                detail={"code": "retention_policy_backfill_rejected", "message": message},
            ) from error
        return RetentionPolicyBackfillView(mode=mode, **asdict(decision))

    @app.post(
        "/v1/attempts/{attempt_id}/retention-holds",
        response_model=RetentionHoldView,
        status_code=201,
    )
    def place_retention_hold(
        request: RetentionHoldCreate,
        attempt_id: str = Path(
            min_length=1, max_length=128, pattern=r"^[A-Za-z0-9_.:-]+$"
        ),
        cluster_id: str = Query(min_length=1, max_length=128),
        principal: MachinePrincipal = Depends(
            authenticator.authenticate_retention_admin
        ),
    ) -> RetentionHoldView:
        if cluster_id not in principal.clusters:
            raise HTTPException(status_code=404, detail={"code": "cluster_not_found"})
        hold_id = str(request.hold_id)
        try:
            service.place_attempt_hold(
                principal.tenant_id,
                cluster_id,
                attempt_id,
                hold_id,
                request.reason,
                placed_by_credential_id=principal.credential_id,
            )
        except ValueError as error:
            raise retention_hold_error(error) from error
        with sessions() as session:
            hold = session.get(AttemptHold, hold_id)
            if hold is None:
                raise HTTPException(
                    status_code=503, detail={"code": "retention_hold_unavailable"}
                )
            return retention_hold_view(hold)

    @app.get(
        "/v1/attempts/{attempt_id}/retention-holds",
        response_model=List[RetentionHoldView],
    )
    def retention_holds(
        attempt_id: str = Path(
            min_length=1, max_length=128, pattern=r"^[A-Za-z0-9_.:-]+$"
        ),
        cluster_id: str = Query(min_length=1, max_length=128),
        state: Optional[str] = Query(default=None, pattern=r"^(active|released)$"),
        limit: int = Query(default=100, ge=1, le=500),
        principal: MachinePrincipal = Depends(
            authenticator.authenticate_retention_admin
        ),
    ) -> List[RetentionHoldView]:
        if cluster_id not in principal.clusters:
            raise HTTPException(status_code=404, detail={"code": "cluster_not_found"})
        statement = select(AttemptHold).where(
            AttemptHold.tenant_id == principal.tenant_id,
            AttemptHold.cluster_id == cluster_id,
            AttemptHold.attempt_id == attempt_id,
        )
        if state is not None:
            statement = statement.where(AttemptHold.state == state)
        statement = statement.order_by(AttemptHold.hold_id).limit(limit)
        with sessions() as session:
            return [
                retention_hold_view(hold)
                for hold in session.scalars(statement).all()
            ]

    @app.delete(
        "/v1/attempts/{attempt_id}/retention-holds/{hold_id}",
        response_model=RetentionHoldView,
    )
    def release_retention_hold(
        attempt_id: str = Path(
            min_length=1, max_length=128, pattern=r"^[A-Za-z0-9_.:-]+$"
        ),
        hold_id: str = Path(
            min_length=36,
            max_length=36,
            pattern=r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$",
        ),
        cluster_id: str = Query(min_length=1, max_length=128),
        principal: MachinePrincipal = Depends(
            authenticator.authenticate_retention_admin
        ),
    ) -> RetentionHoldView:
        if cluster_id not in principal.clusters:
            raise HTTPException(status_code=404, detail={"code": "cluster_not_found"})
        try:
            service.release_attempt_hold(
                hold_id,
                released_by_credential_id=principal.credential_id,
                expected_tenant_id=principal.tenant_id,
                expected_cluster_id=cluster_id,
                expected_attempt_id=attempt_id,
            )
        except ValueError as error:
            raise retention_hold_error(error) from error
        with sessions() as session:
            hold = session.get(AttemptHold, hold_id)
            if hold is None:
                raise HTTPException(
                    status_code=503, detail={"code": "retention_hold_unavailable"}
                )
            return retention_hold_view(hold)
    @app.get("/v1/attempts", response_model=AttemptPage)
    def attempts(
        cluster_id: str = Query(min_length=1, max_length=128),
        cursor: Optional[str] = Query(
            default=None, min_length=1, max_length=128, pattern=r"^[A-Za-z0-9_.:-]+$"
        ),
        limit: int = Query(default=100, ge=1, le=500),
        principal: MachinePrincipal = Depends(authenticator.authenticate_read),
    ) -> AttemptPage:
        if cluster_id not in principal.clusters:
            raise HTTPException(status_code=404, detail={"code": "cluster_not_found"})
        statement = attempt_statement(principal.tenant_id, cluster_id)
        if cursor is not None:
            statement = statement.where(AttemptRecord.attempt_id > cursor)
        statement = statement.order_by(AttemptRecord.attempt_id).limit(limit + 1)
        with sessions() as session:
            rows = session.execute(statement).all()
            has_more = len(rows) > limit
            page = rows[:limit]
            return AttemptPage(
                items=[attempt_view(*row) for row in page],
                next_cursor=page[-1][0].attempt_id if has_more else None,
            )

    @app.get("/v1/attempts/{attempt_id}", response_model=AttemptView)
    def attempt(
        attempt_id: str = Path(
            min_length=1, max_length=128, pattern=r"^[A-Za-z0-9_.:-]+$"
        ),
        cluster_id: str = Query(min_length=1, max_length=128),
        principal: MachinePrincipal = Depends(authenticator.authenticate_read),
    ) -> AttemptView:
        if cluster_id not in principal.clusters:
            raise HTTPException(status_code=404, detail={"code": "cluster_not_found"})
        statement = attempt_statement(principal.tenant_id, cluster_id).where(
            AttemptRecord.attempt_id == attempt_id
        )
        with sessions() as session:
            row = session.execute(statement).one_or_none()
            if row is None:
                raise HTTPException(status_code=404, detail={"code": "attempt_not_found"})
            return attempt_view(*row)

    @app.get("/v1/scheduler/observations", response_model=List[SchedulerObservationView])
    def scheduler_observations(
        cluster_id: str = Query(min_length=1, max_length=128),
        job_id: Optional[str] = Query(default=None, min_length=1, max_length=128),
        limit: int = Query(default=100, ge=1, le=500),
        principal: MachinePrincipal = Depends(authenticator.authenticate_read),
    ) -> List[SchedulerObservationView]:
        if cluster_id not in principal.clusters:
            raise HTTPException(status_code=404, detail={"code": "cluster_not_found"})
        statement = select(SchedulerObservation).where(
            SchedulerObservation.tenant_id == principal.tenant_id,
            SchedulerObservation.cluster_id == cluster_id,
        )
        if job_id is not None:
            statement = statement.where(SchedulerObservation.job_id == job_id)
        statement = statement.order_by(SchedulerObservation.observed_at.desc()).limit(limit)
        with sessions() as session:
            rows = session.execute(statement).scalars().all()
            return [
                SchedulerObservationView(
                    observation_id=row.observation_id,
                    tenant_id=row.tenant_id,
                    cluster_id=row.cluster_id,
                    adapter=row.adapter,
                    adapter_version=row.adapter_version,
                    source_identity=row.source_identity,
                    job_id=row.job_id,
                    array_job_id=row.array_job_id,
                    array_task_id=row.array_task_id,
                    step_id=row.step_id,
                    restart_count=row.restart_count,
                    state=row.state,
                    state_reason=row.state_reason,
                    submitted_at=row.submitted_at,
                    started_at=row.started_at,
                    ended_at=row.ended_at,
                    allocated_nodes=row.allocated_nodes,
                    allocated_cpus=row.allocated_cpus,
                    account=row.account,
                    partition=row.partition,
                    user_ref=row.user_ref,
                    observed_at=row.observed_at,
                    first_seen_at=row.first_seen_at,
                )
                for row in rows
            ]

    @app.get("/v1/scheduler/allocation", response_model=AllocationTimelineView)
    def scheduler_allocation(
        cluster_id: str = Query(min_length=1, max_length=128),
        source_identity: str = Query(min_length=1, max_length=256),
        principal: MachinePrincipal = Depends(authenticator.authenticate_read),
    ) -> AllocationTimelineView:
        if cluster_id not in principal.clusters:
            raise HTTPException(status_code=404, detail={"code": "cluster_not_found"})
        statement = (
            select(SchedulerObservation)
            .where(
                SchedulerObservation.tenant_id == principal.tenant_id,
                SchedulerObservation.cluster_id == cluster_id,
                SchedulerObservation.source_identity == source_identity,
            )
            .order_by(SchedulerObservation.observed_at.desc())
            .limit(501)
        )
        with sessions() as session:
            rows = session.execute(statement).scalars().all()
            if not rows:
                raise HTTPException(status_code=404, detail={"code": "scheduler_attempt_not_found"})
            limited = len(rows) > 500
            timeline = derive_allocation_timeline(list(reversed(rows[:500])))
            coverage_reasons = list(timeline.coverage_reasons)
            if limited:
                coverage_reasons.append("observation_window_limited")
            return AllocationTimelineView(
                source_identity=timeline.source_identity,
                job_id=timeline.job_id,
                latest_state=timeline.latest_state,
                latest_observed_at=timeline.latest_observed_at,
                coverage_status=timeline.coverage_status,
                coverage_reasons=sorted(coverage_reasons),
                intervals=[asdict(interval) for interval in timeline.intervals],
            )

    def resolve_report_revision_in_session(
        session,
        tenant_id: str,
        cluster_id: str,
        attempt_id: str,
        revision_number: Optional[int],
    ) -> tuple[ReportRevision, ReportHead]:
        identity = (tenant_id, cluster_id, attempt_id)
        generation = session.get(AttemptGeneration, identity)
        head = session.get(ReportHead, identity)
        if (
            generation is None
            or generation.deleted_at is not None
            or head is None
            or head.deletion_generation != generation.generation
        ):
            raise HTTPException(status_code=404, detail={"code": "report_not_found"})
        statement = select(ReportRevision).where(
            ReportRevision.tenant_id == tenant_id,
            ReportRevision.cluster_id == cluster_id,
            ReportRevision.attempt_id == attempt_id,
            ReportRevision.deletion_generation == generation.generation,
        )
        if revision_number is None:
            statement = statement.where(ReportRevision.revision_id == head.revision_id)
        else:
            statement = statement.where(ReportRevision.revision_number == revision_number)
        revision = session.scalar(statement)
        if revision is None:
            raise HTTPException(status_code=404, detail={"code": "report_not_found"})
        return revision, head

    def resolve_report_revision(
        tenant_id: str,
        cluster_id: str,
        attempt_id: str,
        revision_number: Optional[int],
    ) -> tuple[ReportRevision, ReportHead]:
        with sessions() as session:
            return resolve_report_revision_in_session(
                session, tenant_id, cluster_id, attempt_id, revision_number
            )

    @app.get("/v1/reports/{attempt_id}", response_model=ReportRevisionView)
    def report_revision(
        attempt_id: str = Path(
            min_length=1, max_length=128, pattern=r"^[A-Za-z0-9_.:-]+$"
        ),
        cluster_id: str = Query(min_length=1, max_length=128),
        revision_number: Optional[int] = Query(default=None, ge=1, le=2**63 - 1),
        principal: MachinePrincipal = Depends(authenticator.authenticate_read),
    ) -> ReportRevisionView:
        if cluster_id not in principal.clusters:
            raise HTTPException(status_code=404, detail={"code": "cluster_not_found"})
        revision, head = resolve_report_revision(
            principal.tenant_id, cluster_id, attempt_id, revision_number
        )
        return ReportRevisionView(
            revision_id=revision.revision_id,
            tenant_id=revision.tenant_id,
            cluster_id=revision.cluster_id,
            attempt_id=revision.attempt_id,
            deletion_generation=revision.deletion_generation,
            revision_number=revision.revision_number,
            input_fingerprint=revision.input_fingerprint,
            segment_count=revision.segment_count,
            record_count=revision.record_count,
            report_sha256=revision.report_sha256,
            parquet_sha256=revision.parquet_sha256,
            parquet_schema_version=revision.parquet_schema_version,
            parquet_row_count=revision.parquet_row_count,
            parquet_available=bool(
                revision.parquet_object_key
                and revision.parquet_sha256
                and revision.parquet_schema_version
            ),
            builder_version=revision.builder_version,
            created_at=revision.created_at,
            current=revision.revision_id == head.revision_id,
            download_available="evidence:download" in principal.permissions,
        )

    def evidence_export_grant_view(
        grant: EvidenceExportGrant,
    ) -> EvidenceExportGrantView:
        def normalized_utc(value: Optional[datetime]) -> Optional[datetime]:
            if value is not None and value.tzinfo is None:
                return value.replace(tzinfo=timezone.utc)
            return value

        expires_at = normalized_utc(grant.expires_at)
        if grant.consumed_at is not None:
            state = "consumed"
        elif grant.cancelled_at is not None:
            state = "cancelled"
        elif expires_at <= utc_now():
            state = "expired"
        else:
            state = "active"
        return EvidenceExportGrantView(
            grant_id=grant.grant_id,
            tenant_id=grant.tenant_id,
            cluster_id=grant.cluster_id,
            attempt_id=grant.attempt_id,
            revision_id=grant.revision_id,
            revision_number=grant.revision_number,
            artifact_kind=grant.artifact_kind,
            reason=grant.reason,
            approved_by_credential_id=grant.approved_by_credential_id,
            created_at=normalized_utc(grant.created_at),
            expires_at=expires_at,
            state=state,
            cancelled_at=normalized_utc(grant.cancelled_at),
            cancelled_by_credential_id=grant.cancelled_by_credential_id,
            cancellation_reason=grant.cancellation_reason,
            consumed_at=normalized_utc(grant.consumed_at),
            consumed_by_credential_id=grant.consumed_by_credential_id,
            download_id=grant.download_id,
        )

    @app.post(
        "/v1/reports/{attempt_id}/export-grants",
        response_model=EvidenceExportGrantView,
        status_code=201,
    )
    def create_evidence_export_grant(
        request: EvidenceExportGrantCreate,
        attempt_id: str = Path(
            min_length=1, max_length=128, pattern=r"^[A-Za-z0-9_.:-]+$"
        ),
        cluster_id: str = Query(min_length=1, max_length=128),
        revision_number: Optional[int] = Query(default=None, ge=1, le=2**63 - 1),
        principal: MachinePrincipal = Depends(
            authenticator.authenticate_evidence_approver
        ),
    ) -> EvidenceExportGrantView:
        if cluster_id not in principal.clusters:
            raise HTTPException(status_code=404, detail={"code": "cluster_not_found"})
        identity = (principal.tenant_id, cluster_id, attempt_id)
        now = utc_now()
        with sessions.begin() as session:
            lock_stream(session, f"attempt:{':'.join(identity)}")
            revision, _ = resolve_report_revision_in_session(
                session,
                principal.tenant_id,
                cluster_id,
                attempt_id,
                revision_number,
            )
            if request.artifact_kind == "parquet" and (
                not revision.parquet_object_key or not revision.parquet_sha256
            ):
                raise HTTPException(
                    status_code=409,
                    detail={"code": "report_artifact_not_available"},
                )
            grant = EvidenceExportGrant(
                grant_id=str(uuid.uuid4()),
                tenant_id=principal.tenant_id,
                cluster_id=cluster_id,
                attempt_id=attempt_id,
                revision_id=revision.revision_id,
                revision_number=revision.revision_number,
                artifact_kind=request.artifact_kind,
                reason=request.reason,
                approved_by_credential_id=principal.credential_id,
                created_at=now,
                expires_at=now + timedelta(seconds=request.expires_in_seconds),
                cancelled_at=None,
                cancelled_by_credential_id=None,
                cancellation_reason=None,
                consumed_at=None,
                consumed_by_credential_id=None,
                download_id=None,
            )
            session.add(grant)
        return evidence_export_grant_view(grant)

    @app.get(
        "/v1/evidence-export-grants",
        response_model=List[EvidenceExportGrantView],
    )
    def evidence_export_grant_history(
        cluster_id: str = Query(min_length=1, max_length=128),
        attempt_id: Optional[str] = Query(
            default=None, min_length=1, max_length=128, pattern=r"^[A-Za-z0-9_.:-]+$"
        ),
        limit: int = Query(default=100, ge=1, le=500),
        principal: MachinePrincipal = Depends(
            authenticator.authenticate_evidence_approver
        ),
    ) -> List[EvidenceExportGrantView]:
        if cluster_id not in principal.clusters:
            raise HTTPException(status_code=404, detail={"code": "cluster_not_found"})
        statement = select(EvidenceExportGrant).where(
            EvidenceExportGrant.tenant_id == principal.tenant_id,
            EvidenceExportGrant.cluster_id == cluster_id,
        )
        if attempt_id is not None:
            statement = statement.where(EvidenceExportGrant.attempt_id == attempt_id)
        statement = statement.order_by(
            EvidenceExportGrant.created_at.desc(),
            EvidenceExportGrant.grant_id,
        ).limit(limit)
        with sessions() as session:
            return [
                evidence_export_grant_view(grant)
                for grant in session.scalars(statement).all()
            ]

    @app.post(
        "/v1/evidence-export-grants/{grant_id}/cancellation",
        response_model=EvidenceExportGrantView,
    )
    def cancel_evidence_export_grant(
        request: EvidenceExportGrantCancellation,
        grant_id: uuid.UUID = Path(),
        cluster_id: str = Query(min_length=1, max_length=128),
        principal: MachinePrincipal = Depends(
            authenticator.authenticate_evidence_approver
        ),
    ) -> EvidenceExportGrantView:
        if cluster_id not in principal.clusters:
            raise HTTPException(status_code=404, detail={"code": "cluster_not_found"})
        with sessions.begin() as session:
            lock_stream(session, f"evidence-export-grant:{grant_id}")
            grant = session.get(EvidenceExportGrant, str(grant_id))
            if (
                grant is None
                or grant.tenant_id != principal.tenant_id
                or grant.cluster_id != cluster_id
            ):
                raise HTTPException(
                    status_code=404,
                    detail={"code": "evidence_export_grant_not_found"},
                )
            if grant.cancelled_at is not None:
                if (
                    grant.cancelled_by_credential_id == principal.credential_id
                    and grant.cancellation_reason == request.reason
                ):
                    return evidence_export_grant_view(grant)
                raise HTTPException(
                    status_code=409,
                    detail={"code": "evidence_export_grant_cancellation_conflict"},
                )
            if grant.consumed_at is not None:
                raise HTTPException(
                    status_code=409,
                    detail={"code": "evidence_export_grant_consumed"},
                )
            expires_at = grant.expires_at
            if expires_at.tzinfo is None:
                expires_at = expires_at.replace(tzinfo=timezone.utc)
            if expires_at <= utc_now():
                raise HTTPException(
                    status_code=409,
                    detail={"code": "evidence_export_grant_expired"},
                )
            grant.cancelled_at = utc_now()
            grant.cancelled_by_credential_id = principal.credential_id
            grant.cancellation_reason = request.reason
        return evidence_export_grant_view(grant)

    @app.get(
        "/v1/evidence-downloads",
        response_model=List[EvidenceDownloadAuditView],
    )
    def evidence_download_history(
        cluster_id: str = Query(min_length=1, max_length=128),
        attempt_id: Optional[str] = Query(
            default=None, min_length=1, max_length=128, pattern=r"^[A-Za-z0-9_.:-]+$"
        ),
        limit: int = Query(default=100, ge=1, le=500),
        principal: MachinePrincipal = Depends(
            authenticator.authenticate_evidence_download
        ),
    ) -> List[EvidenceDownloadAuditView]:
        if cluster_id not in principal.clusters:
            raise HTTPException(status_code=404, detail={"code": "cluster_not_found"})
        statement = select(EvidenceDownloadAudit).where(
            EvidenceDownloadAudit.tenant_id == principal.tenant_id,
            EvidenceDownloadAudit.cluster_id == cluster_id,
        )
        if attempt_id is not None:
            statement = statement.where(
                EvidenceDownloadAudit.attempt_id == attempt_id
            )
        statement = statement.order_by(
            EvidenceDownloadAudit.downloaded_at.desc(),
            EvidenceDownloadAudit.download_id,
        ).limit(limit)
        with sessions() as session:
            rows = session.scalars(statement).all()
            return [
                EvidenceDownloadAuditView(
                    download_id=row.download_id,
                    tenant_id=row.tenant_id,
                    cluster_id=row.cluster_id,
                    attempt_id=row.attempt_id,
                    revision_id=row.revision_id,
                    revision_number=row.revision_number,
                    artifact_kind=row.artifact_kind,
                    payload_sha256=row.payload_sha256,
                    payload_bytes=row.payload_bytes,
                    downloaded_by_credential_id=row.downloaded_by_credential_id,
                    downloaded_at=row.downloaded_at,
                )
                for row in rows
            ]

    download_capacity = DownloadCapacity(
        settings.max_concurrent_evidence_downloads,
        settings.max_concurrent_evidence_downloads_per_tenant,
    )

    @app.get("/v1/reports/{attempt_id}/artifact")
    def report_artifact(
        request: Request,
        attempt_id: str = Path(
            min_length=1, max_length=128, pattern=r"^[A-Za-z0-9_.:-]+$"
        ),
        cluster_id: str = Query(min_length=1, max_length=128),
        grant_id: uuid.UUID = Query(),
        principal: MachinePrincipal = Depends(
            authenticator.authenticate_evidence_download
        ),
    ) -> Response:
        if cluster_id not in principal.clusters:
            raise HTTPException(status_code=404, detail={"code": "cluster_not_found"})
        download_capacity.acquire(request, principal.tenant_id)
        identity = (principal.tenant_id, cluster_id, attempt_id)
        download_id = str(uuid.uuid4())
        with sessions.begin() as session:
            lock_stream(session, f"attempt:{':'.join(identity)}")
            lock_stream(session, f"evidence-export-grant:{grant_id}")
            grant = session.get(EvidenceExportGrant, str(grant_id))
            if (
                grant is None
                or grant.tenant_id != principal.tenant_id
                or grant.cluster_id != cluster_id
                or grant.attempt_id != attempt_id
            ):
                raise HTTPException(
                    status_code=404,
                    detail={"code": "evidence_export_grant_not_found"},
                )
            if grant.approved_by_credential_id == principal.credential_id:
                raise HTTPException(
                    status_code=403,
                    detail={"code": "evidence_export_self_approval_forbidden"},
                )
            if grant.cancelled_at is not None:
                raise HTTPException(
                    status_code=409,
                    detail={"code": "evidence_export_grant_cancelled"},
                )
            expires_at = grant.expires_at
            if expires_at.tzinfo is None:
                expires_at = expires_at.replace(tzinfo=timezone.utc)
            if grant.consumed_at is not None:
                raise HTTPException(
                    status_code=409,
                    detail={"code": "evidence_export_grant_consumed"},
                )
            if expires_at <= utc_now():
                raise HTTPException(
                    status_code=409,
                    detail={"code": "evidence_export_grant_expired"},
                )
            revision, _ = resolve_report_revision_in_session(
                session,
                principal.tenant_id,
                cluster_id,
                attempt_id,
                grant.revision_number,
            )
            if revision.revision_id != grant.revision_id:
                raise HTTPException(
                    status_code=409,
                    detail={"code": "evidence_export_grant_revision_changed"},
                )
            artifact_kind = grant.artifact_kind
            if artifact_kind == "parquet":
                object_key = revision.parquet_object_key
                digest = revision.parquet_sha256
                media_type = "application/vnd.apache.parquet"
                extension = "parquet"
            else:
                object_key = revision.report_object_key
                digest = revision.report_sha256
                media_type = "application/json"
                extension = "json"
            if not object_key or not digest:
                raise HTTPException(
                    status_code=409,
                    detail={"code": "report_artifact_not_available"},
                )
            try:
                payload = objects.read_verified_bounded(
                    object_key,
                    digest,
                    settings.max_evidence_download_bytes,
                )
            except ObjectSizeLimitError as exc:
                raise HTTPException(
                    status_code=413,
                    detail={"code": "report_artifact_too_large"},
                ) from exc
            except ObjectIntegrityError as exc:
                raise HTTPException(
                    status_code=503,
                    detail={"code": "report_artifact_unavailable"},
                ) from exc
            session.add(
                EvidenceDownloadAudit(
                    download_id=download_id,
                    tenant_id=principal.tenant_id,
                    cluster_id=cluster_id,
                    attempt_id=attempt_id,
                    revision_id=revision.revision_id,
                    revision_number=revision.revision_number,
                    artifact_kind=artifact_kind,
                    payload_sha256=digest,
                    payload_bytes=len(payload),
                    downloaded_by_credential_id=principal.credential_id,
                    downloaded_at=utc_now(),
                )
            )
            grant.consumed_at = utc_now()
            grant.consumed_by_credential_id = principal.credential_id
            grant.download_id = download_id
        safe_attempt = attempt_id.replace(":", "-")
        return Response(
            content=payload,
            media_type=media_type,
            headers={
                "Cache-Control": "no-store",
                "Content-Disposition": (
                    f'attachment; filename="ranklens-{safe_attempt}-r'
                    f'{revision.revision_number}.{extension}"'
                ),
                "ETag": f'"{digest}"',
                "X-Content-SHA256": digest,
                "X-Content-Type-Options": "nosniff",
                "X-RankLens-Download-ID": download_id,
            },
        )

    @app.get(
        "/v1/reports/{attempt_id}/rank-aggregates",
        response_model=RankAggregateView,
    )
    def report_rank_aggregates(
        attempt_id: str = Path(
            min_length=1, max_length=128, pattern=r"^[A-Za-z0-9_.:-]+$"
        ),
        cluster_id: str = Query(min_length=1, max_length=128),
        revision_number: Optional[int] = Query(default=None, ge=1, le=2**63 - 1),
        principal: MachinePrincipal = Depends(authenticator.authenticate_read),
    ) -> RankAggregateView:
        if cluster_id not in principal.clusters:
            raise HTTPException(status_code=404, detail={"code": "cluster_not_found"})
        revision, _ = resolve_report_revision(
            principal.tenant_id, cluster_id, attempt_id, revision_number
        )
        if (
            revision.parquet_schema_version != "normalized-record-v2"
            or not revision.parquet_object_key
            or not revision.parquet_sha256
        ):
            raise HTTPException(
                status_code=409,
                detail={"code": "rank_projection_unavailable"},
            )
        try:
            payload = objects.read_verified(
                revision.parquet_object_key, revision.parquet_sha256
            )
            aggregate = aggregate_rank_summaries(payload)
        except ObjectIntegrityError as exc:
            raise HTTPException(
                status_code=503, detail={"code": "report_artifact_unavailable"}
            ) from exc
        except RankAggregateError as exc:
            raise HTTPException(
                status_code=422,
                detail={"code": "rank_query_rejected", "message": str(exc)},
            ) from exc
        return RankAggregateView(
            revision_id=revision.revision_id,
            revision_number=revision.revision_number,
            attempt_id=revision.attempt_id,
            parquet_schema_version="normalized-record-v2",
            **asdict(aggregate),
        )

    # Wrap the response pipeline so slots are held through ASGI delivery.
    app.add_middleware(DownloadCapacityCleanup, capacity=download_capacity)
    return app


def application() -> FastAPI:
    return create_app(Settings.from_environment())


def main() -> int:
    parser = argparse.ArgumentParser(description="Run the RankLens enterprise ingestion API")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8080)
    arguments = parser.parse_args()
    import uvicorn

    uvicorn.run(
        "ranklens_enterprise.api:application",
        factory=True,
        host=arguments.host,
        port=arguments.port,
        proxy_headers=False,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
