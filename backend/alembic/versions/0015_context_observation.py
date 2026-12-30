"""Latest measured context projection, with no synthetic initial observation."""

import sqlalchemy as sa
from alembic import op

revision = "0015_context_observation"
down_revision = "0014_manual_exit"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "context_observations",
        sa.Column(
            "id",
            sa.Integer(),
            primary_key=True,
            autoincrement=False,
            comment="Latest projection observation, key 1.",
        ),
        sa.Column(
            "started_at",
            sa.DateTime(timezone=True),
            nullable=False,
            comment="Actual projection start UTC.",
        ),
        sa.Column(
            "finished_at",
            sa.DateTime(timezone=True),
            nullable=False,
            comment="Actual projection finish UTC.",
        ),
        sa.Column(
            "duration_seconds",
            sa.Float(53),
            nullable=False,
            comment="Measured elapsed seconds, including failed passes.",
        ),
        sa.Column(
            "succeeded", sa.Boolean(), nullable=False, comment="False for failure or lost lease."
        ),
        sa.CheckConstraint("id = 1", name="ck_context_observation_singleton"),
        sa.CheckConstraint(
            "duration_seconds >= 0 AND duration_seconds < 'Infinity'::float8",
            name="ck_context_observation_duration",
        ),
    )


def downgrade() -> None:
    op.drop_table("context_observations")
