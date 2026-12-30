"""Observed portfolio equity and durable entry pause (DDL only)."""

import sqlalchemy as sa
from alembic import op

revision = "0012_portfolio_controls"
down_revision = "0011_analysis_decisions"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_index(
        "ix_trade_cycles_environment_closed", "trade_cycles", ["environment", "closed_at"]
    )
    op.create_index("ix_fills_environment_time", "fills", ["environment", "exchange_time"])
    op.create_table(
        "portfolio_equity_samples",
        sa.Column("environment", sa.String(8), primary_key=True, comment="Execution mode."),
        sa.Column(
            "bucket_at",
            sa.DateTime(timezone=True),
            primary_key=True,
            comment="Sampling bucket; not the actual observation time.",
        ),
        sa.Column(
            "sampled_at",
            sa.DateTime(timezone=True),
            nullable=False,
            comment="Exact first verified UTC observation in sampling bucket.",
        ),
        sa.Column(
            "equity_usdt",
            sa.Numeric(38, 18),
            nullable=False,
            comment="Observed account equity; never reconstructed from future quotes.",
        ),
        sa.CheckConstraint("equity_usdt >= 0", name="ck_portfolio_equity_nonnegative"),
    )
    op.create_index(
        "ix_portfolio_equity_mode_time", "portfolio_equity_samples", ["environment", "sampled_at"]
    )
    op.create_table(
        "trading_control_state",
        sa.Column("environment", sa.String(8), primary_key=True, comment="Execution mode."),
        sa.Column(
            "entries_paused",
            sa.Boolean(),
            nullable=False,
            comment="Blocks entries, preserves positions and protective orders.",
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            comment="UTC change committed with operator audit.",
        ),
    )


def downgrade() -> None:
    op.drop_table("trading_control_state")
    op.drop_table("portfolio_equity_samples")
    op.drop_index("ix_fills_environment_time", table_name="fills")
    op.drop_index("ix_trade_cycles_environment_closed", table_name="trade_cycles")
