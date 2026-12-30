"""Separate durable observation-only LLM queue, stage cache and spending ledger."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "0016_llm_pipeline"
down_revision = "0015_context_observation"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "llm_runs",
        sa.Column("run_id", sa.String(64), primary_key=True),
        sa.Column(
            "snapshot_id",
            sa.BigInteger(),
            sa.ForeignKey("context_snapshots.id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column("environment", sa.String(8), nullable=False),
        sa.Column("input_hash", sa.String(64), nullable=False),
        sa.Column("configuration_hash", sa.String(64), nullable=False),
        sa.Column("status", sa.String(16), nullable=False),
        sa.Column("requested_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("payload", postgresql.JSONB(), nullable=False),
        sa.Column("execution_allowed", sa.Boolean(), nullable=False),
        sa.Column("lease_owner", sa.String(64), nullable=True),
        sa.Column("lease_until", sa.DateTime(timezone=True), nullable=True),
        sa.Column("fence", sa.Integer(), nullable=False),
        sa.UniqueConstraint(
            "environment", "input_hash", "configuration_hash", name="uq_llm_run_input_config"
        ),
        sa.CheckConstraint("execution_allowed = false", name="ck_llm_run_observation_only"),
        sa.CheckConstraint(
            "status IN ('queued', 'running', 'completed', 'failed')", name="ck_llm_run_status"
        ),
        sa.CheckConstraint("fence >= 0", name="ck_llm_run_fence"),
    )
    op.create_index(
        "ix_llm_runs_environment_requested", "llm_runs", ["environment", "requested_at"]
    )
    op.create_index("ix_llm_runs_status_lease", "llm_runs", ["status", "lease_until"])
    op.create_table(
        "llm_stage_cache",
        sa.Column("cache_key", sa.String(64), primary_key=True),
        sa.Column("output_payload", postgresql.JSONB(), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
    )
    op.create_index("ix_llm_stage_cache_expires", "llm_stage_cache", ["expires_at"])
    op.create_table(
        "llm_reservations",
        sa.Column("id", sa.BigInteger(), primary_key=True, autoincrement=True),
        sa.Column(
            "run_id",
            sa.String(64),
            sa.ForeignKey("llm_runs.run_id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column("provider", sa.String(100), nullable=False),
        sa.Column("budget_day", sa.Date(), nullable=False),
        sa.Column("prompt_key", sa.String(32), nullable=False),
        sa.Column("model_id", sa.String(200), nullable=False),
        sa.Column("currency", sa.String(3), nullable=False),
        sa.Column("reserved_amount", sa.Numeric(20, 8), nullable=False),
        sa.Column("actual_amount", sa.Numeric(20, 8), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.CheckConstraint("reserved_amount > 0", name="ck_llm_reservation_positive"),
        sa.CheckConstraint(
            "actual_amount IS NULL OR actual_amount >= 0", name="ck_llm_reservation_actual"
        ),
    )
    op.create_index(
        "ix_llm_reservations_provider_day",
        "llm_reservations",
        ["provider", "currency", "budget_day"],
    )
    op.create_index("ix_llm_reservations_run", "llm_reservations", ["run_id"])


def downgrade() -> None:
    op.drop_table("llm_reservations")
    op.drop_table("llm_stage_cache")
    op.drop_table("llm_runs")
