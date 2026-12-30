"""Separate operator, autopilot lifecycle, and position entry pauses."""

import sqlalchemy as sa
from alembic import op

revision = "0026_scoped_entry_pauses"
down_revision = "0025_demo_admission_revision"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "trading_control_state",
        sa.Column("operator_paused", sa.Boolean(), server_default=sa.false(), nullable=False),
    )
    op.add_column(
        "trading_control_state",
        sa.Column("autopilot_paused", sa.Boolean(), server_default=sa.false(), nullable=False),
    )
    op.add_column(
        "trading_control_state",
        sa.Column("position_pause_iteration_id", sa.String(64)),
    )
    # Legacy writes shared one flag, so the final audit writer cannot prove the
    # absence of an operator hold. Require an explicit release of legacy pauses.
    op.execute("""
        UPDATE trading_control_state AS controls
        SET autopilot_paused = TRUE
        WHERE controls.environment = 'demo' AND controls.entries_paused
          AND EXISTS (
            SELECT 1 FROM autopilot_controls AS pilot
            WHERE pilot.environment = controls.environment AND NOT pilot.enabled
          )
    """)
    op.execute("""
        UPDATE trading_control_state
        SET operator_paused = TRUE
        WHERE entries_paused
    """)


def downgrade() -> None:
    op.drop_column("trading_control_state", "position_pause_iteration_id")
    op.drop_column("trading_control_state", "autopilot_paused")
    op.drop_column("trading_control_state", "operator_paused")
