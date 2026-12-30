"""Persist the original LLM expiry and price boundaries across outbox recovery."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "0021_order_admission_guard"
down_revision = "0020_native_stop_trigger"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("order_intents", sa.Column("admission_guard", postgresql.JSONB(), nullable=True))


def downgrade() -> None:
    op.drop_column("order_intents", "admission_guard")
