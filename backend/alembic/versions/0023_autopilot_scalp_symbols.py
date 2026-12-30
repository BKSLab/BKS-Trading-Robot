"""Expand the DEMO autopilot iteration symbol constraint for the scalp watchlist."""

from alembic import op

revision = "0023_autopilot_scalp_symbols"
down_revision = "0022_llm_request_keys"
branch_labels = None
depends_on = None

_TABLE = "autopilot_iterations"
_CONSTRAINT = "ck_autopilot_iteration_symbol"


def upgrade() -> None:
    op.drop_constraint(_CONSTRAINT, _TABLE, type_="check")
    op.create_check_constraint(
        _CONSTRAINT,
        _TABLE,
        "symbol IN ('BTCUSDT', 'ETHUSDT', 'SOLUSDT', 'XRPUSDT', 'ADAUSDT', 'LINKUSDT')",
    )


def downgrade() -> None:
    op.drop_constraint(_CONSTRAINT, _TABLE, type_="check")
    op.create_check_constraint(_CONSTRAINT, _TABLE, "symbol IN ('ETHUSDT', 'BTCUSDT')")
