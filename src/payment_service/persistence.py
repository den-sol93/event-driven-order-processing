"""PostgreSQL schema and transactions for the payment service."""

import sqlalchemy as sa
from sqlalchemy import CheckConstraint, Index
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

metadata = sa.MetaData()

payments = sa.Table(
    "payments",
    metadata,
    sa.Column("id", sa.Uuid, primary_key=True),
    sa.Column("correlation_id", sa.Uuid, nullable=False),
    sa.Column("amount_minor", sa.BigInteger, nullable=False),
    sa.Column("currency", sa.String(3), nullable=False),
    sa.Column(
        "created_at",
        sa.DateTime(timezone=True),
        nullable=False,
        server_default=sa.func.now(),
    ),
    sa.Column("order_id", sa.Uuid, nullable=False),
    sa.Column("status", sa.String(16), nullable=False),
    sa.Column("reason_code", sa.String(64), nullable=True),
    CheckConstraint("amount_minor > 0", name="ck_payments_amount_positive"),
    CheckConstraint(
        "currency IN ('RUB', 'USD', 'EUR')", name="ck_payments_currency_valid"
    ),
    sa.UniqueConstraint("order_id", name="uq_payments_order_id"),
    CheckConstraint(
        "status IN ('completed', 'failed')", name="ck_payments_status_valid"
    ),
    CheckConstraint(
        "(status = 'failed') = (reason_code IS NOT NULL)",
        name="ck_payments_reason_required_on_failure",
    ),
    CheckConstraint(
        "reason_code IS NULL OR reason_code ~ '^[a-z][a-z0-9_]{0,63}$'",
        name="ck_payments_reason_pattern",
    ),
)

outbox = sa.Table(
    "outbox",
    metadata,
    sa.Column("event_id", sa.Uuid, primary_key=True),
    sa.Column("order_id", sa.Uuid, nullable=False),
    sa.Column("topic", sa.Text, nullable=False),
    sa.Column("payload", sa.LargeBinary, nullable=False),
    sa.Column(
        "created_at",
        sa.DateTime(timezone=True),
        nullable=False,
        server_default=sa.func.now(),
    ),
    sa.Column(
        "next_attempt_at",
        sa.DateTime(timezone=True),
        nullable=False,
        server_default=sa.func.now(),
    ),
    sa.Column("attempts", sa.Integer, nullable=False, server_default=sa.text("0")),
    sa.Column("lease_token", sa.Uuid, nullable=True),
    sa.Column("lease_expires_at", sa.DateTime(timezone=True), nullable=True),
    sa.Column("published_at", sa.DateTime(timezone=True), nullable=True),
    CheckConstraint("attempts >= 0", name="ck_outbox_attempts_non_negative"),
    CheckConstraint(
        "(lease_token IS NULL AND lease_expires_at IS NULL) "
        "OR (lease_token IS NOT NULL AND lease_expires_at IS NOT NULL)",
        name="ck_outbox_lease_consistency",
    ),
    CheckConstraint(
        "published_at IS NULL OR (lease_token IS NULL AND lease_expires_at IS NULL)",
        name="ck_outbox_published_clears_lease",
    ),
    Index(
        "ix_outbox_pending",
        "next_attempt_at",
        "event_id",
        postgresql_where=sa.text("published_at IS NULL"),
    ),
)

processed_events = sa.Table(
    "processed_events",
    metadata,
    sa.Column("consumer_name", sa.Text, nullable=False),
    sa.Column("event_id", sa.Uuid, nullable=False),
    sa.Column(
        "processed_at",
        sa.DateTime(timezone=True),
        nullable=False,
        server_default=sa.func.now(),
    ),
    sa.PrimaryKeyConstraint("consumer_name", "event_id", name="pk_processed_events"),
)


def create_database(
    url: sa.URL,
) -> tuple[AsyncEngine, async_sessionmaker[AsyncSession]]:
    """Create async database engine and session factory."""
    engine = create_async_engine(
        url,
        pool_size=5,
        max_overflow=0,
        pool_timeout=5,
        pool_pre_ping=True,
        hide_parameters=True,
        connect_args={"connect_timeout": 5},
    )
    return engine, async_sessionmaker(engine, expire_on_commit=False)
