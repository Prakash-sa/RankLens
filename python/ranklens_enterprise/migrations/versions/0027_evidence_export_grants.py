"""Add one-time revision-bound evidence export grants."""

from __future__ import annotations
from typing import Sequence, Union
import sqlalchemy as sa
from alembic import op

revision: str = "0027_evidence_export_grants"
down_revision: Union[str, Sequence[str], None] = "0026_evidence_download_audits"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "evidence_export_grants",
        sa.Column("grant_id", sa.String(36), primary_key=True),
        sa.Column("tenant_id", sa.String(128), nullable=False),
        sa.Column("cluster_id", sa.String(128), nullable=False),
        sa.Column("attempt_id", sa.String(128), nullable=False),
        sa.Column("revision_id", sa.String(36), nullable=False),
        sa.Column("revision_number", sa.BigInteger(), nullable=False),
        sa.Column("artifact_kind", sa.String(16), nullable=False),
        sa.Column("reason", sa.String(512), nullable=False),
        sa.Column("approved_by_credential_id", sa.String(128), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("consumed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("consumed_by_credential_id", sa.String(128), nullable=True),
        sa.Column("download_id", sa.String(36), nullable=True),
    )
    op.create_index(
        "ix_evidence_export_grant_scope",
        "evidence_export_grants",
        ["tenant_id", "cluster_id", "attempt_id", "created_at"],
    )
    op.create_index(
        "ix_evidence_export_grant_expiry",
        "evidence_export_grants",
        ["expires_at", "grant_id"],
    )


def downgrade() -> None:
    op.drop_index(
        "ix_evidence_export_grant_expiry",
        table_name="evidence_export_grants",
    )
    op.drop_index(
        "ix_evidence_export_grant_scope",
        table_name="evidence_export_grants",
    )
    op.drop_table("evidence_export_grants")
