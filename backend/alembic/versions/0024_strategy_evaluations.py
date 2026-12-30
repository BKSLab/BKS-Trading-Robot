"""Add the deterministic strategy evaluation journal."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "0024_strategy_evaluations"
down_revision = "0023_autopilot_scalp_symbols"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "strategy_evaluations",
        sa.Column("id", sa.BigInteger(), primary_key=True),
        sa.Column("strategy_id", sa.String(32), nullable=False),
        sa.Column("symbol", sa.String(20), nullable=False),
        sa.Column("evaluated_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("status", sa.String(24), nullable=False),
        sa.Column("event_key", sa.String(180), nullable=False),
        sa.Column("config_hash", sa.String(64), nullable=False),
        sa.Column("data_source", sa.String(100), nullable=False),
        sa.Column("shadow_all_pairs", sa.Boolean(), nullable=False),
        sa.Column("evaluation", postgresql.JSONB(), nullable=False),
        sa.Column("provenance", postgresql.JSONB(), nullable=False),
        sa.UniqueConstraint(
            "strategy_id",
            "symbol",
            "config_hash",
            "data_source",
            "event_key",
            name="uq_strategy_evaluation_event",
        ),
    )
    for suffix, columns in (
        ("time", ["evaluated_at", "id"]),
        ("symbol_time", ["symbol", "evaluated_at", "id"]),
        ("status_time", ["status", "evaluated_at", "id"]),
        ("pair_time", ["strategy_id", "symbol", "evaluated_at", "id"]),
    ):
        op.create_index(f"ix_strategy_evaluations_{suffix}", "strategy_evaluations", columns)
    op.create_table(
        "strategy_selector_attempts",
        sa.Column("provider", sa.String(32), primary_key=True),
        sa.Column("budget_day", sa.Date(), primary_key=True),
        sa.Column("slot", sa.BigInteger(), primary_key=True),
        sa.Column("currency", sa.String(3), nullable=False),
        sa.Column("reserved_amount", sa.Numeric(20, 8), nullable=False),
        sa.CheckConstraint("reserved_amount > 0", name="ck_strategy_selector_attempt_positive"),
    )
    op.create_index(
        "ix_strategy_selector_attempts_provider_day",
        "strategy_selector_attempts",
        ["provider", "currency", "budget_day"],
    )


def downgrade() -> None:
    op.drop_table("strategy_selector_attempts")
    op.drop_table("strategy_evaluations")
