"""Allow explicitly allocated demo exits and persist their exchange quantity step."""

import sqlalchemy as sa
from alembic import op

revision = "0018_demo_manual_exit"
down_revision = "0017_market_slippage"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.drop_constraint("ck_manual_exit_paper", "manual_exit_commands", type_="check")
    op.create_check_constraint(
        "ck_manual_exit_execution_mode", "manual_exit_commands", "environment IN ('paper', 'demo')"
    )
    op.add_column(
        "manual_exit_allocations", sa.Column("quantity_step", sa.Numeric(38, 18), nullable=True)
    )
    op.create_check_constraint(
        "ck_manual_exit_quantity_step",
        "manual_exit_allocations",
        "quantity_step IS NULL OR quantity_step > 0",
    )


def downgrade() -> None:
    # PostgreSQL rolls this transaction back if demo history exists; never delete trading facts.
    op.drop_constraint("ck_manual_exit_execution_mode", "manual_exit_commands", type_="check")
    op.create_check_constraint(
        "ck_manual_exit_paper", "manual_exit_commands", "environment = 'paper'"
    )
    op.drop_constraint("ck_manual_exit_quantity_step", "manual_exit_allocations", type_="check")
    op.drop_column("manual_exit_allocations", "quantity_step")
