"""Audit cancellation of active evidence export grants."""

from __future__ import annotations

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

revision: str = "0028_evidence_export_grant_cancellations"
down_revision: Union[str, Sequence[str], None] = "0027_evidence_export_grants"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "evidence_export_grants",
        sa.Column("cancelled_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.add_column(
        "evidence_export_grants",
        sa.Column("cancelled_by_credential_id", sa.String(128), nullable=True),
    )
    op.add_column(
        "evidence_export_grants",
        sa.Column("cancellation_reason", sa.String(512), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("evidence_export_grants", "cancellation_reason")
    op.drop_column("evidence_export_grants", "cancelled_by_credential_id")
    op.drop_column("evidence_export_grants", "cancelled_at")
