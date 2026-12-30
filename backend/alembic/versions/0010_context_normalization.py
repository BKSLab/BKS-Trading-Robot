"""Immutable normalization history, raw revisions and private context updates.

Revision ID: 0010_context_normalization
Revises: 0009_context_raw_parser_payload
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision: str = "0010_context_normalization"
down_revision: str | None = "0009_context_raw_parser_payload"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.drop_constraint("uq_context_raw_items_source_external", "context_raw_items")
    op.add_column(
        "context_raw_items",
        sa.Column(
            "ingestion_key",
            sa.String(64),
            nullable=True,
            comment="Identity/content key; NULL для legacy raw без backfill.",
        ),
    )
    op.add_column(
        "context_raw_items",
        sa.Column(
            "normalization_error",
            sa.String(128),
            nullable=True,
            comment="Код ошибки нормализации; без содержимого источника.",
        ),
    )
    op.create_unique_constraint(
        "uq_context_raw_items_ingestion", "context_raw_items", ["source_id", "ingestion_key"]
    )
    op.add_column(
        "context_event_evidence",
        sa.Column(
            "raw_item_id",
            sa.BigInteger(),
            sa.ForeignKey("context_raw_items.id", ondelete="RESTRICT"),
            nullable=True,
            comment="Raw observation; NULL legacy.",
        ),
    )
    op.add_column(
        "context_event_evidence",
        sa.Column(
            "observed_at",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="Время наблюдения свидетельства; NULL legacy.",
        ),
    )
    op.create_unique_constraint(
        "uq_context_evidence_raw", "context_event_evidence", ["raw_item_id"]
    )
    op.add_column(
        "context_metric_samples",
        sa.Column(
            "raw_item_id",
            sa.BigInteger(),
            sa.ForeignKey("context_raw_items.id", ondelete="RESTRICT"),
            nullable=True,
            comment="Raw metric observation; NULL legacy.",
        ),
    )
    op.create_unique_constraint(
        "uq_context_metric_raw_name", "context_metric_samples", ["raw_item_id", "metric_name"]
    )
    op.add_column(
        "context_snapshots",
        sa.Column(
            "input_hash",
            sa.String(64),
            nullable=True,
            comment="Hash детерминированных входов; NULL legacy.",
        ),
    )
    op.create_unique_constraint("uq_context_snapshot_input", "context_snapshots", ["input_hash"])
    op.create_table(
        "context_event_revisions",
        sa.Column("id", sa.BigInteger(), sa.Identity(), primary_key=True),
        sa.Column(
            "event_id",
            sa.BigInteger(),
            sa.ForeignKey("context_events.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column(
            "raw_item_id",
            sa.BigInteger(),
            sa.ForeignKey("context_raw_items.id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column("observed_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("published_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("identity_key", sa.String(64), nullable=False),
        sa.Column("canonical_url", sa.String(2048), nullable=False),
        sa.Column("fingerprint", sa.String(64), nullable=False),
        sa.Column("cluster_key", sa.String(64), nullable=False),
        sa.Column("language", sa.String(16), nullable=False),
        sa.Column("primary", sa.Boolean(), nullable=False),
        sa.Column("payload", JSONB(), nullable=False),
        sa.UniqueConstraint("raw_item_id", name="uq_context_revision_raw"),
    )
    for name, columns in (
        ("event_observed", ["event_id", "observed_at"]),
        ("identity", ["identity_key"]),
        ("cluster_observed", ["cluster_key", "observed_at"]),
        ("canonical", ["canonical_url"]),
    ):
        op.create_index(f"ix_context_revision_{name}", "context_event_revisions", columns)
    op.create_table(
        "context_updates",
        sa.Column("id", sa.BigInteger(), sa.Identity(), primary_key=True),
        sa.Column("kind", sa.String(40), nullable=False),
        sa.Column("entity_id", sa.BigInteger(), nullable=False),
        sa.Column("payload", JSONB(), nullable=False),
        sa.Column("idempotency_key", sa.String(128), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.UniqueConstraint("idempotency_key", name="uq_context_update_key"),
    )
    for table, comments in {
        "context_event_revisions": {
            "id": "Append-only revision key.",
            "event_id": "Stable story identity.",
            "raw_item_id": "Immutable raw provenance.",
            "observed_at": "UTC knowledge boundary.",
            "published_at": "Declared publication time.",
            "identity_key": "Source item identity hash.",
            "canonical_url": "Canonical evidence URL.",
            "fingerprint": "Normalized content hash.",
            "cluster_key": "Exact normalized story cluster key.",
            "language": "Language, und when unknown.",
            "primary": "Official primary provenance.",
            "payload": "Immutable ContextEvent JSON.",
        },
        "context_updates": {
            "id": "Monotonic durable stream cursor.",
            "kind": "Private context event kind.",
            "entity_id": "Referenced entity key.",
            "payload": "No credentials/HTML bodies.",
            "idempotency_key": "Unique projection idempotency key.",
            "created_at": "Recorded UTC time.",
        },
    }.items():
        for column, comment in comments.items():
            op.alter_column(table, column, comment=comment)


def downgrade() -> None:
    # A database with actual revisions cannot fit the old lossy external-id
    # uniqueness. PostgreSQL rejects that downgrade instead of deleting history.
    op.create_unique_constraint(
        "uq_context_raw_items_source_external", "context_raw_items", ["source_id", "external_id"]
    )
    op.drop_table("context_updates")
    op.drop_table("context_event_revisions")
    op.drop_constraint("uq_context_snapshot_input", "context_snapshots")
    op.drop_column("context_snapshots", "input_hash")
    op.drop_constraint("uq_context_metric_raw_name", "context_metric_samples")
    op.drop_column("context_metric_samples", "raw_item_id")
    op.drop_constraint("uq_context_evidence_raw", "context_event_evidence")
    op.drop_column("context_event_evidence", "observed_at")
    op.drop_column("context_event_evidence", "raw_item_id")
    op.drop_constraint("uq_context_raw_items_ingestion", "context_raw_items")
    op.drop_column("context_raw_items", "normalization_error")
    op.drop_column("context_raw_items", "ingestion_key")
