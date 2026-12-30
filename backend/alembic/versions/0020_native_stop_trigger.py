"""Keep the native Spot trigger in the durable intent before outbox dispatch."""

import sqlalchemy as sa
from alembic import op

revision = "0020_native_stop_trigger"
down_revision = "0019_autopilot"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("order_intents", sa.Column("trigger_price", sa.Numeric(38, 18), nullable=True))
    op.create_check_constraint(
        "ck_order_intents_native_trigger",
        "order_intents",
        "trigger_price IS NULL OR (trigger_price > 0 AND side = 'Sell' "
        "AND order_type = 'Market' AND order_filter IN ('tpslOrder', 'StopOrder') "
        "AND take_profit IS NULL AND stop_loss IS NULL AND slippage_tolerance IS NULL "
        "AND tp_order_type IS NULL AND sl_order_type IS NULL "
        "AND tp_limit_price IS NULL AND sl_limit_price IS NULL)",
    )


def downgrade() -> None:
    op.drop_constraint("ck_order_intents_native_trigger", "order_intents", type_="check")
    op.drop_column("order_intents", "trigger_price")
