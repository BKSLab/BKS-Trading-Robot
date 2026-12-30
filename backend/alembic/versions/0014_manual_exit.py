"""Explicit paper close commands and atomic cycle-to-intent allocation."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "0014_manual_exit"
down_revision = "0013_paper_state"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "manual_exit_commands",
        sa.Column("command_id", sa.String(64), primary_key=True),
        sa.Column("environment", sa.String(8), nullable=False),
        sa.Column("cycle_ids", postgresql.JSONB(), nullable=False),
        sa.Column("errors", postgresql.JSONB(), nullable=False),
        sa.Column("actor", sa.String(100), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.CheckConstraint("environment = 'paper'", name="ck_manual_exit_paper"),
    )
    op.create_table(
        "manual_exit_allocations",
        sa.Column(
            "intent_id", sa.String(64), sa.ForeignKey("order_intents.intent_id"), primary_key=True
        ),
        sa.Column(
            "cycle_id", sa.String(100), sa.ForeignKey("trade_cycles.trade_cycle_id"), nullable=False
        ),
        sa.Column(
            "command_id",
            sa.String(64),
            sa.ForeignKey("manual_exit_commands.command_id"),
            nullable=False,
        ),
        sa.Column("requested_qty", sa.Numeric(38, 18), nullable=False),
        sa.Column("active", sa.Boolean(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("released_at", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint("requested_qty > 0", name="ck_manual_exit_positive_qty"),
    )
    op.create_index(
        "uq_manual_exit_active_cycle",
        "manual_exit_allocations",
        ["cycle_id"],
        unique=True,
        postgresql_where=sa.text("active"),
    )
    op.create_index(
        "uq_manual_exit_command_cycle",
        "manual_exit_allocations",
        ["command_id", "cycle_id"],
        unique=True,
    )


def downgrade() -> None:
    op.drop_table("manual_exit_allocations")
    op.drop_table("manual_exit_commands")
