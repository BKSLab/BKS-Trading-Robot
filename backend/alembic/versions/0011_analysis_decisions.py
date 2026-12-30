"""Mock-analysis, signal and no-trade decision journals (DDL only)."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "0011_analysis_decisions"
down_revision = "0010_context_normalization"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "analysis_runs",
        sa.Column(
            "analysis_run_id", sa.String(64), primary_key=True, comment="Immutable analysis run id."
        ),
        sa.Column(
            "snapshot_id",
            sa.BigInteger(),
            sa.ForeignKey("context_snapshots.id"),
            nullable=False,
            comment="Exact input snapshot.",
        ),
        sa.Column(
            "environment", sa.String(8), nullable=False, comment="Journal execution environment."
        ),
        sa.Column("symbol", sa.String(16), nullable=False, comment="MVP symbol."),
        sa.Column(
            "mode", sa.String(16), nullable=False, comment="Mock only; no provider is selected."
        ),
        sa.Column(
            "analysis_version", sa.String(32), nullable=False, comment="Mock contract version."
        ),
        sa.Column(
            "input_hash", sa.String(64), nullable=False, comment="Bounded structured input SHA256."
        ),
        sa.Column(
            "input_payload", postgresql.JSONB(), nullable=False, comment="Validated bounded input."
        ),
        sa.Column(
            "result_payload",
            postgresql.JSONB(),
            nullable=False,
            comment="Validated observation/error only.",
        ),
        sa.Column(
            "generated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            comment="Actual UTC generation time.",
        ),
        sa.Column(
            "latency_ms", sa.Integer(), nullable=True, comment="Measured elapsed milliseconds."
        ),
        sa.Column("error_code", sa.String(64), nullable=True, comment="Safe failure code."),
        sa.Column("correlation_id", sa.String(128), nullable=True, comment="Request trace id."),
        sa.Column("execution_allowed", sa.Boolean(), nullable=False, comment="Always false."),
        sa.UniqueConstraint(
            "environment", "input_hash", "analysis_version", name="uq_analysis_input_version"
        ),
        sa.CheckConstraint(
            "mode = 'mock' AND execution_allowed = false", name="ck_analysis_mock_only"
        ),
    )
    op.create_index(
        "ix_analysis_environment_generated", "analysis_runs", ["environment", "generated_at"]
    )
    op.create_table(
        "signals",
        sa.Column("signal_id", sa.String(64), primary_key=True, comment="Stable observation id."),
        sa.Column("environment", sa.String(8), nullable=False, comment="Journal environment."),
        sa.Column("symbol", sa.String(16), nullable=False, comment="MVP symbol."),
        sa.Column(
            "snapshot_id",
            sa.BigInteger(),
            sa.ForeignKey("context_snapshots.id"),
            nullable=False,
            comment="Input snapshot.",
        ),
        sa.Column(
            "analysis_run_id",
            sa.String(64),
            sa.ForeignKey("analysis_runs.analysis_run_id"),
            nullable=False,
            comment="Analysis journal reference.",
        ),
        sa.Column("input_hash", sa.String(64), nullable=False, comment="Input SHA256."),
        sa.Column(
            "observed_at",
            sa.DateTime(timezone=True),
            nullable=False,
            comment="Actual UTC observation time.",
        ),
        sa.Column(
            "analysis_status",
            sa.String(24),
            nullable=False,
            comment="Observation status, never buy/sell.",
        ),
        sa.UniqueConstraint("analysis_run_id", name="uq_signal_analysis_run"),
    )
    op.create_table(
        "decisions",
        sa.Column("decision_id", sa.String(64), primary_key=True, comment="Immutable decision id."),
        sa.Column(
            "signal_id",
            sa.String(64),
            sa.ForeignKey("signals.signal_id"),
            nullable=False,
            comment="Input signal.",
        ),
        sa.Column(
            "snapshot_id",
            sa.BigInteger(),
            sa.ForeignKey("context_snapshots.id"),
            nullable=False,
            comment="Input snapshot.",
        ),
        sa.Column(
            "analysis_run_id",
            sa.String(64),
            sa.ForeignKey("analysis_runs.analysis_run_id"),
            nullable=False,
            comment="Input analysis run.",
        ),
        sa.Column("environment", sa.String(8), nullable=False, comment="Journal environment."),
        sa.Column("symbol", sa.String(16), nullable=False, comment="MVP symbol."),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            comment="Actual UTC decision time.",
        ),
        sa.Column("action", sa.String(16), nullable=False, comment="Only no_trade is supported."),
        sa.Column(
            "strategy_version", sa.String(32), nullable=False, comment="No-trade stub version."
        ),
        sa.Column("execution_allowed", sa.Boolean(), nullable=False, comment="Always false."),
        sa.Column(
            "reason_codes",
            postgresql.JSONB(),
            nullable=False,
            comment="Structured refusal reasons.",
        ),
        sa.Column("input_hash", sa.String(64), nullable=False, comment="Analysis input SHA256."),
        sa.Column(
            "trace",
            postgresql.JSONB(),
            nullable=False,
            comment="Explicit empty risk/order/fill/PnL links.",
        ),
        sa.Column("correlation_id", sa.String(128), nullable=True, comment="Request trace id."),
        sa.UniqueConstraint("analysis_run_id", name="uq_decision_analysis_run"),
        sa.CheckConstraint(
            "action = 'no_trade' AND execution_allowed = false", name="ck_decision_no_trade_only"
        ),
    )
    op.create_index("ix_decision_environment_created", "decisions", ["environment", "created_at"])


def downgrade() -> None:
    op.drop_table("decisions")
    op.drop_table("signals")
    op.drop_table("analysis_runs")
