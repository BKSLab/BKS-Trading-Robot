"""Preserve bounded structured adapter fields for later normalization.

Revision ID: 0009_context_raw_parser_payload
Revises: 0008_admin_sessions_outbox
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0009_context_raw_parser_payload"
down_revision: str | None = "0008_admin_sessions_outbox"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "context_raw_items",
        sa.Column(
            "parser_payload",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
            comment="Bounded исходные поля адаптера (JSONB); не нормализованный event.",
        ),
    )


def downgrade() -> None:
    op.drop_column("context_raw_items", "parser_payload")
