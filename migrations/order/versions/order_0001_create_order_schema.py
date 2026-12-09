"""Создание схемы заказов

Revision ID: order_0001
Revises:
"""

import sqlalchemy as sa
from alembic import op

revision = "order_0001"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    # ### Команды сгенерированы Alembic и могут требовать правки ###
    op.create_table(
        "orders",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("correlation_id", sa.Uuid(), nullable=False),
        sa.Column("amount_minor", sa.BigInteger(), nullable=False),
        sa.Column("currency", sa.String(length=3), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "status",
            sa.String(length=24),
            server_default="pending_payment",
            nullable=False,
        ),
        sa.CheckConstraint(
            "currency IN ('RUB', 'USD', 'EUR')", name="check_currency_allowed"
        ),
        sa.CheckConstraint(
            "status IN ('pending_payment', 'paid', 'payment_failed')",
            name="check_status_allowed",
        ),
        sa.CheckConstraint("amount_minor > 0", name="check_amount_minor_positive"),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_table(
        "outbox",
        sa.Column("event_id", sa.Uuid(), nullable=False),
        sa.Column("order_id", sa.Uuid(), nullable=False),
        sa.Column("topic", sa.Text(), nullable=False),
        sa.Column("payload", sa.LargeBinary(), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "next_attempt_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "attempts", sa.Integer(), server_default=sa.text("0"), nullable=False
        ),
        sa.Column("lease_token", sa.Uuid(), nullable=True),
        sa.Column("lease_expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("published_at", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint(
            "(lease_token IS NULL AND lease_expires_at IS NULL) OR (lease_token IS NOT NULL AND lease_expires_at IS NOT NULL)",
            name="check_lease_token_expires_together",
        ),
        sa.CheckConstraint("attempts >= 0", name="check_attempts_non_negative"),
        sa.CheckConstraint(
            "published_at IS NULL OR (lease_token IS NULL AND lease_expires_at IS NULL)",
            name="check_published_implies_lease_cleared",
        ),
        sa.PrimaryKeyConstraint("event_id"),
    )
    op.create_index(
        "ix_outbox_pending",
        "outbox",
        ["next_attempt_at", "event_id"],
        unique=False,
        postgresql_where=sa.text("published_at IS NULL"),
    )
    op.create_table(
        "processed_events",
        sa.Column("consumer_name", sa.Text(), nullable=False),
        sa.Column("event_id", sa.Uuid(), nullable=False),
        sa.Column(
            "processed_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint(
            "consumer_name", "event_id", name="processed_events_pkey"
        ),
    )
    # ### Конец команд Alembic ###


def downgrade() -> None:
    # ### Команды сгенерированы Alembic и могут требовать правки ###
    op.drop_table("processed_events")
    op.drop_index(
        "ix_outbox_pending",
        table_name="outbox",
        postgresql_where=sa.text("published_at IS NULL"),
    )
    op.drop_table("outbox")
    op.drop_table("orders")
    # ### Конец команд Alembic ###
