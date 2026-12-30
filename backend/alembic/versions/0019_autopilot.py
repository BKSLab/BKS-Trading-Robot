"""Persist DEMO autopilot control, schedule deduplication and versioned audit."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "0019_autopilot"
down_revision = "0018_demo_manual_exit"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "autopilot_controls",
        sa.Column("environment", sa.String(8), primary_key=True),
        sa.Column("enabled", sa.Boolean(), nullable=False),
        sa.Column("status", sa.String(16), nullable=False),
        sa.Column("run_id", sa.String(64), nullable=True),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("stopped_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("next_analysis_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("max_completed_cycles", sa.Integer(), nullable=False),
        sa.Column("configuration_hash", sa.String(64), nullable=True),
        sa.Column("configuration", postgresql.JSONB(), nullable=False),
        sa.Column("last_error", sa.String(2000), nullable=True),
        sa.Column("version", sa.Integer(), nullable=False),
        sa.CheckConstraint("environment = 'demo'", name="ck_autopilot_control_demo"),
        sa.CheckConstraint(
            "status IN ('stopped', 'running', 'paused', 'completed', 'failed')",
            name="ck_autopilot_control_status",
        ),
        sa.CheckConstraint("enabled = (status = 'running')", name="ck_autopilot_control_enabled"),
        sa.CheckConstraint(
            "status <> 'running' OR (run_id IS NOT NULL AND started_at IS NOT NULL)",
            name="ck_autopilot_control_running",
        ),
        sa.CheckConstraint("version >= 0", name="ck_autopilot_control_version"),
        sa.CheckConstraint(
            "max_completed_cycles BETWEEN 1 AND 100", name="ck_autopilot_control_cycles"
        ),
        sa.CheckConstraint(
            "stopped_at IS NULL OR started_at IS NULL OR stopped_at >= started_at",
            name="ck_autopilot_control_times",
        ),
    )
    op.create_table(
        "autopilot_iterations",
        sa.Column("iteration_id", sa.String(64), primary_key=True),
        sa.Column("idempotency_key", sa.String(128), nullable=False),
        sa.Column("run_id", sa.String(64), nullable=False),
        sa.Column("environment", sa.String(8), nullable=False),
        sa.Column("symbol", sa.String(20), nullable=False),
        sa.Column("scheduled_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("status", sa.String(24), nullable=False),
        sa.Column(
            "snapshot_id",
            sa.BigInteger(),
            sa.ForeignKey("context_snapshots.id", ondelete="RESTRICT"),
            nullable=True,
        ),
        sa.Column(
            "llm_run_id",
            sa.String(64),
            sa.ForeignKey("llm_runs.run_id", ondelete="RESTRICT"),
            nullable=True,
        ),
        sa.Column("decision", postgresql.JSONB(), nullable=True),
        sa.Column("action", sa.String(16), nullable=True),
        sa.Column("reason_codes", postgresql.JSONB(), nullable=False),
        # Reserve this deterministic identity before journal insertion / network I/O.
        sa.Column("order_intent_id", sa.String(64), nullable=True),
        sa.Column(
            "trade_cycle_id",
            sa.String(64),
            sa.ForeignKey("trade_cycles.trade_cycle_id", ondelete="RESTRICT"),
            nullable=True,
        ),
        sa.Column("proposal", postgresql.JSONB(), nullable=True),
        sa.Column("metadata", postgresql.JSONB(), nullable=False),
        sa.Column("error_code", sa.String(100), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("version", sa.Integer(), nullable=False),
        sa.CheckConstraint("environment = 'demo'", name="ck_autopilot_iteration_demo"),
        sa.CheckConstraint(
            "symbol IN ('ETHUSDT', 'BTCUSDT')", name="ck_autopilot_iteration_symbol"
        ),
        sa.CheckConstraint(
            "status IN ('scheduled', 'analyzing', 'awaiting_llm', 'validating', "
            "'submitting', 'monitoring', 'completed', 'skipped', 'failed')",
            name="ck_autopilot_iteration_status",
        ),
        sa.CheckConstraint("version >= 0", name="ck_autopilot_iteration_version"),
        sa.CheckConstraint("updated_at >= created_at", name="ck_autopilot_iteration_updated"),
        sa.CheckConstraint(
            "finished_at IS NULL OR finished_at >= created_at",
            name="ck_autopilot_iteration_finished",
        ),
        sa.UniqueConstraint(
            "environment", "idempotency_key", name="uq_autopilot_iteration_idempotency"
        ),
        sa.UniqueConstraint(
            "environment", "symbol", "scheduled_at", name="uq_autopilot_iteration_schedule"
        ),
        sa.UniqueConstraint("environment", "order_intent_id", name="uq_autopilot_iteration_intent"),
        sa.UniqueConstraint("environment", "trade_cycle_id", name="uq_autopilot_iteration_cycle"),
    )
    op.create_index(
        "ix_autopilot_iterations_run_created",
        "autopilot_iterations",
        ["environment", "run_id", "created_at"],
    )
    op.create_index(
        "ix_autopilot_iterations_status", "autopilot_iterations", ["environment", "status"]
    )


def downgrade() -> None:
    op.drop_index("ix_autopilot_iterations_status", table_name="autopilot_iterations")
    op.drop_index("ix_autopilot_iterations_run_created", table_name="autopilot_iterations")
    op.drop_table("autopilot_iterations")
    op.drop_table("autopilot_controls")
