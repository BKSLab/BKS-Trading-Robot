"""Keep a stable scheduler request associated with content-deduplicated LLM work."""

import sqlalchemy as sa
from alembic import op

revision = "0022_llm_request_keys"
down_revision = "0021_order_admission_guard"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "llm_request_keys",
        sa.Column("environment", sa.String(8), nullable=False),
        sa.Column("request_key", sa.String(64), nullable=False),
        sa.Column(
            "run_id",
            sa.String(64),
            sa.ForeignKey("llm_runs.run_id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("environment", "request_key"),
    )


def downgrade() -> None:
    op.drop_table("llm_request_keys")
