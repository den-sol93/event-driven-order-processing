"""PostgreSQL schema and transactions for the order service."""

import sqlalchemy as sa
from sqlalchemy import CheckConstraint, Index, MetaData, func
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

metadata = MetaData()


orders = sa.Table(
    "orders",
    metadata,
    sa.Column("id", sa.Uuid, primary_key=True),
    sa.Column("correlation_id", sa.Uuid, nullable=False),
    sa.Column("amount_minor", sa.BigInteger, nullable=False),
    sa.Column("currency", sa.String(3), nullable=False),
    sa.Column(
        "created_at",
        sa.DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    ),
    sa.Column(
        "status", sa.String(24), nullable=False, server_default="pending_payment"
    ),
    CheckConstraint("amount_minor > 0", name="check_amount_minor_positive"),
    CheckConstraint("currency IN ('RUB', 'USD', 'EUR')", name="check_currency_allowed"),
    CheckConstraint(
        "status IN ('pending_payment', 'paid', 'payment_failed')",
        name="check_status_allowed",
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
        server_default=func.now(),
    ),
    sa.Column(
        "next_attempt_at",
        sa.DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    ),
    sa.Column("attempts", sa.Integer, nullable=False, server_default=sa.text("0")),
    sa.Column("lease_token", sa.Uuid, nullable=True),
    sa.Column("lease_expires_at", sa.DateTime(timezone=True), nullable=True),
    sa.Column("published_at", sa.DateTime(timezone=True), nullable=True),
    CheckConstraint("attempts >= 0", name="check_attempts_non_negative"),
    CheckConstraint(
        "(lease_token IS NULL AND lease_expires_at IS NULL) OR (lease_token IS NOT NULL AND lease_expires_at IS NOT NULL)",
        name="check_lease_token_expires_together",
    ),
    CheckConstraint(
        "published_at IS NULL OR (lease_token IS NULL AND lease_expires_at IS NULL)",
        name="check_published_implies_lease_cleared",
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
        server_default=func.now(),
    ),
    sa.PrimaryKeyConstraint("consumer_name", "event_id", name="processed_events_pkey"),
)


Index(
    "ix_outbox_pending",
    outbox.c.next_attempt_at,
    outbox.c.event_id,
    postgresql_where=outbox.c.published_at.is_(None),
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
