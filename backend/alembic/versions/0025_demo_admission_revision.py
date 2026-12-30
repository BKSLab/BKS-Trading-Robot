"""Version the journal facts used by background DEMO admission."""

import sqlalchemy as sa
from alembic import op

revision = "0025_demo_admission_revision"
down_revision = "0024_strategy_evaluations"
branch_labels = None
depends_on = None

_SOURCES = (
    "order_intents",
    "exchange_orders",
    "fills",
    "trade_cycles",
    "protection_status",
    "submission_outbox",
    "manual_exit_allocations",
    "manual_exit_commands",
    "trading_control_state",
    "autopilot_controls",
    "autopilot_iterations",
    "private_stream_events",
)


def upgrade() -> None:
    op.create_table(
        "demo_admission_revision",
        sa.Column("id", sa.Integer, primary_key=True),
        sa.Column("version", sa.BigInteger, nullable=False),
        sa.Column("queued_buy_link", sa.String(36)),
        sa.CheckConstraint("id = 1", name="ck_demo_admission_revision_singleton"),
    )
    op.execute("INSERT INTO demo_admission_revision (id, version) VALUES (1, 0)")
    op.execute("""
        CREATE FUNCTION version_demo_admission() RETURNS trigger LANGUAGE plpgsql AS $$
        DECLARE
            previous jsonb;
            current_row jsonb;
            added_buy varchar(36);
        BEGIN
            IF TG_OP <> 'INSERT' THEN previous := to_jsonb(OLD); END IF;
            IF TG_OP <> 'DELETE' THEN current_row := to_jsonb(NEW); END IF;
            IF coalesce(previous->>'environment', '') NOT IN ('', 'demo')
               AND coalesce(current_row->>'environment', '') NOT IN ('', 'demo') THEN
                RETURN NULL;
            END IF;
            IF TG_OP = 'INSERT' AND current_row->>'environment' NOT IN ('demo', '') THEN
                RETURN NULL;
            END IF;
            IF TG_OP = 'DELETE' AND previous->>'environment' NOT IN ('demo', '') THEN
                RETURN NULL;
            END IF;
            IF TG_OP = 'UPDATE' AND previous = current_row THEN RETURN NULL; END IF;
            IF TG_TABLE_NAME = 'exchange_orders' AND TG_OP = 'UPDATE'
               AND previous - 'updated_at' - 'protection_metadata'
                   = current_row - 'updated_at' - 'protection_metadata'
               AND (previous->'protection_metadata') - 'exchange_updated_at'
                   = (current_row->'protection_metadata') - 'exchange_updated_at' THEN
                RETURN NULL;
            END IF;
            IF TG_TABLE_NAME = 'protection_status' AND TG_OP = 'UPDATE'
               AND previous - 'checked_at' - 'payload' = current_row - 'checked_at' - 'payload'
               AND (previous->'payload') - 'checked_at'
                   = (current_row->'payload') - 'checked_at' THEN
                RETURN NULL;
            END IF;

            IF TG_TABLE_NAME = 'private_stream_events' THEN
                IF TG_OP <> 'INSERT'
                   OR split_part(current_row->>'topic', '.', 1)
                      NOT IN ('wallet', 'order', 'execution') THEN
                    RETURN NULL;
                END IF;
            ELSIF TG_TABLE_NAME = 'trading_control_state' AND TG_OP = 'UPDATE'
               AND previous->'environment' = current_row->'environment'
               AND previous->'entries_paused' = current_row->'entries_paused' THEN
                RETURN NULL;
            ELSIF TG_TABLE_NAME = 'autopilot_controls' AND TG_OP = 'UPDATE'
               AND previous->'environment' = current_row->'environment'
               AND previous->'enabled' = current_row->'enabled'
               AND previous->'status' = current_row->'status'
               AND previous->'run_id' = current_row->'run_id'
               AND previous->'configuration' = current_row->'configuration'
               AND previous->'configuration_hash' = current_row->'configuration_hash' THEN
                RETURN NULL;
            ELSIF TG_TABLE_NAME = 'autopilot_iterations' THEN
                -- Only proof of a real, monitoring BUY can affect exit conflict rules.
                IF (coalesce(previous->>'status', '') NOT IN ('submitting', 'monitoring')
                    OR previous->>'order_intent_id' IS NULL)
                   AND (coalesce(current_row->>'status', '') NOT IN ('submitting', 'monitoring')
                    OR current_row->>'order_intent_id' IS NULL) THEN
                    RETURN NULL;
                END IF;
                IF TG_OP = 'UPDATE' AND previous->>'status' = 'submitting'
                   AND current_row->>'trade_cycle_id' IS NULL
                   AND EXISTS (SELECT 1 FROM order_intents
                               WHERE intent_id = current_row->>'order_intent_id'
                                 AND status = 'PENDING_SUBMISSION') THEN
                    RETURN NULL;
                END IF;
            ELSIF TG_TABLE_NAME = 'submission_outbox' THEN
                IF TG_OP = 'INSERT' AND current_row->>'state' = 'QUEUED'
                   AND EXISTS (SELECT 1 FROM order_intents
                               WHERE intent_id = current_row->>'intent_id' AND side = 'Buy') THEN
                    -- The order_intents insert already records this reservation.
                    RETURN NULL;
                END IF;
                IF TG_OP = 'UPDATE' AND previous - 'created_at' = current_row - 'created_at' THEN
                    RETURN NULL;
                END IF;
            ELSIF TG_TABLE_NAME = 'order_intents' AND TG_OP = 'INSERT'
                  AND current_row->>'environment' = 'demo' AND current_row->>'side' = 'Buy'
                  AND current_row->>'status' = 'PENDING_SUBMISSION' THEN
                added_buy := current_row->>'order_link_id';
            END IF;

            UPDATE demo_admission_revision
            SET version = version + 1, queued_buy_link = added_buy WHERE id = 1;
            RETURN NULL;
        END;
        $$
        """)
    for table in _SOURCES:
        op.execute(f"""
            CREATE TRIGGER demo_admission_changed
            AFTER INSERT OR UPDATE OR DELETE ON {table}
            FOR EACH ROW EXECUTE FUNCTION version_demo_admission()
            """)


def downgrade() -> None:
    for table in reversed(_SOURCES):
        op.execute(f"DROP TRIGGER demo_admission_changed ON {table}")
    op.execute("DROP FUNCTION version_demo_admission()")
    op.drop_table("demo_admission_revision")
