"""Server sessions and durable order submission queue (T2.10), DDL only."""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0008_admin_sessions_outbox"
down_revision: str | None = "0007_context"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Создать сессии и очередь; intent и outbox фиксируются вместе."""
    op.create_table(
        "admin_sessions",
        sa.Column("token_hash", sa.String(64), primary_key=True),
        sa.Column("csrf_token", sa.String(64), nullable=False),
        sa.Column("credential_version", sa.String(64), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
    )
    op.create_index("ix_admin_sessions_expires_at", "admin_sessions", ["expires_at"])
    op.create_table(
        "submission_outbox",
        sa.Column(
            "intent_id",
            sa.String(64),
            sa.ForeignKey("order_intents.intent_id", ondelete="CASCADE"),
            primary_key=True,
        ),
        sa.Column("state", sa.String(12), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.create_index(
        "ix_submission_outbox_state_created_at", "submission_outbox", ["state", "created_at"]
    )


def downgrade() -> None:
    """Удалить очередь и сессии."""
    op.drop_table("submission_outbox")
    op.drop_table("admin_sessions")
