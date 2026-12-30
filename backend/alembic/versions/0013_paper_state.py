"""Durable paper execution state; no account seeding or data rewrite."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "0013_paper_state"
down_revision = "0012_portfolio_controls"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "paper_execution_state",
        sa.Column("environment", sa.String(8), primary_key=True, comment="Only paper account."),
        sa.Column("revision", sa.BigInteger(), nullable=False, comment="CAS state revision."),
        sa.Column(
            "schema_version", sa.Integer(), nullable=False, comment="Snapshot format version."
        ),
        sa.Column(
            "snapshot", postgresql.JSONB(), nullable=False, comment="Exact full paper state."
        ),
        sa.Column(
            "snapshot_sha256", sa.String(64), nullable=False, comment="Canonical JSON SHA256."
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            comment="UTC durable mutation.",
        ),
        sa.CheckConstraint("environment = 'paper'", name="ck_paper_state_environment"),
        sa.CheckConstraint("revision > 0", name="ck_paper_state_revision"),
        sa.CheckConstraint("schema_version > 0", name="ck_paper_state_schema_version"),
        sa.CheckConstraint(
            "octet_length(snapshot::text) <= 9437184", name="ck_paper_state_snapshot_size"
        ),
    )


def downgrade() -> None:
    op.drop_table("paper_execution_state")
