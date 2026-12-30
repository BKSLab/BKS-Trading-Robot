"""Preserve the exchange slippage guard through durable order dispatch.

Revision ID: 0017_market_slippage
Revises: 0016_llm_pipeline
"""

import sqlalchemy as sa
from alembic import op

revision = "0017_market_slippage"
down_revision = "0016_llm_pipeline"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("order_intents", sa.Column("slippage_tolerance", sa.Numeric(4, 2), nullable=True))
    op.create_check_constraint(
        "ck_order_intents_slippage",
        "order_intents",
        "slippage_tolerance IS NULL OR (slippage_tolerance BETWEEN 0.01 AND 10 "
        "AND order_type = 'Market' AND order_filter = 'Order' "
        "AND take_profit IS NULL AND stop_loss IS NULL "
        "AND tp_order_type IS NULL AND sl_order_type IS NULL "
        "AND tp_limit_price IS NULL AND sl_limit_price IS NULL)",
    )


def downgrade() -> None:
    op.drop_constraint("ck_order_intents_slippage", "order_intents", type_="check")
    op.drop_column("order_intents", "slippage_tolerance")
