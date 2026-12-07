"""Verify both migration histories and transaction behavior on PostgreSQL."""

import asyncio
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import cast
from uuid import UUID, uuid4

import pytest
from alembic import command
from alembic.config import Config
from psycopg.errors import UniqueViolation
from sqlalchemy import URL, Table, create_engine, func, inspect, select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from sqlalchemy.pool import NullPool
from testcontainers.compose import DockerCompose

from order_service import persistence as orders
from payment_service import persistence as payments

ROOT = Path(__file__).resolve().parents[1]
type DatabaseFactory = Callable[
    [URL], tuple[AsyncEngine, async_sessionmaker[AsyncSession]]
]


@dataclass(frozen=True)
class DatabaseCase:
    url: URL
    alembic: Config
    entity: Table
    outbox: Table
    inbox: Table
    create_database: DatabaseFactory


@pytest.fixture(params=["orders", "payments"])
def database(
    stand: DockerCompose, request: pytest.FixtureRequest
) -> Iterator[DatabaseCase]:
    role = cast(str, request.param)
    port = stand.get_service_port(f"{role}-db", 5432)
    assert port is not None
    url = URL.create(
        "postgresql+psycopg",
        username=role,
        password=role,
        host="127.0.0.1",
        port=port,
        database=role,
    )
    module = orders if role == "orders" else payments
    entity = orders.orders if role == "orders" else payments.payments
    directory = "order" if role == "orders" else "payment"
    config = Config(str(ROOT / "migrations" / directory / "alembic.ini"))

    with pytest.MonkeyPatch.context() as env:
        env.setenv(
            f"{role.upper()}_DATABASE_URL", url.render_as_string(hide_password=False)
        )
        command.upgrade(config, "head")
        yield DatabaseCase(
            url,
            config,
            entity,
            module.outbox,
            module.processed_events,
            module.create_database,
        )


def test_migrations_match_the_service_metadata(database: DatabaseCase) -> None:
    engine = create_engine(database.url, poolclass=NullPool)
    try:
        expected = {
            "alembic_version",
            database.entity.name,
            "outbox",
            "processed_events",
        }
        assert set(inspect(engine).get_table_names()) == expected
        command.check(database.alembic)
        with engine.connect() as connection:
            inspection = inspect(connection)
            index = next(
                item
                for item in inspection.get_indexes("outbox")
                if item["name"] == "ix_outbox_pending"
            )
            assert index["column_names"] == ["next_attempt_at", "event_id"]
            assert "published_at IS NULL" in str(
                index["dialect_options"]["postgresql_where"]
            )
            assert inspection.get_pk_constraint("processed_events")[
                "constrained_columns"
            ] == [
                "consumer_name",
                "event_id",
            ]
            if database.entity.name == "payments":
                assert ["order_id"] in [
                    item["column_names"]
                    for item in inspection.get_unique_constraints("payments")
                ]
        command.downgrade(database.alembic, "base")
        assert set(inspect(engine).get_table_names()) == {"alembic_version"}
        command.upgrade(database.alembic, "head")
        assert set(inspect(engine).get_table_names()) == expected
    finally:
        engine.dispose()


def test_transaction_commit_and_atomic_rollback(database: DatabaseCase) -> None:
    with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runner:
        runner.run(assert_transactions(database))


async def assert_transactions(database: DatabaseCase) -> None:
    engine, sessions = database.create_database(database.url)
    try:
        async with sessions.begin() as writer, engine.connect() as reader:
            committed = await write_changes(writer, database, uuid4())
            assert (
                await reader.scalar(
                    select(func.count())
                    .select_from(database.entity)
                    .where(database.entity.c.id == committed)
                )
                == 0
            )

        rolled_back_event = uuid4()
        with pytest.raises(IntegrityError) as failure:
            async with sessions.begin() as writer:
                rolled_back = await write_changes(writer, database, rolled_back_event)
                await writer.execute(
                    database.inbox.insert(),
                    {"consumer_name": "integration", "event_id": rolled_back_event},
                )
        assert isinstance(failure.value.orig, UniqueViolation)

        async with engine.connect() as reader:
            assert (
                await reader.scalar(
                    select(database.entity.c.id).where(
                        database.entity.c.id == committed
                    )
                )
                == committed
            )
            assert (
                await reader.scalar(
                    select(database.entity.c.id).where(
                        database.entity.c.id == rolled_back
                    )
                )
                is None
            )
            assert (
                await reader.scalar(
                    select(database.outbox.c.event_id).where(
                        database.outbox.c.event_id == rolled_back_event
                    )
                )
                is None
            )
            assert (
                await reader.scalar(
                    select(database.inbox.c.event_id).where(
                        database.inbox.c.event_id == rolled_back_event
                    )
                )
                is None
            )
            assert (
                await reader.scalar(select(func.count()).select_from(database.outbox))
                == 1
            )
            assert (
                await reader.scalar(select(func.count()).select_from(database.inbox))
                == 1
            )
    finally:
        await engine.dispose()


async def write_changes(
    session: AsyncSession, database: DatabaseCase, event_id: UUID
) -> UUID:
    entity_id = uuid4()
    order_id = entity_id
    values: dict[str, object] = {
        "id": entity_id,
        "correlation_id": uuid4(),
        "amount_minor": 129900,
        "currency": "RUB",
    }
    if database.entity.name == "payments":
        order_id = uuid4()
        values.update(order_id=order_id, status="completed")
    await session.execute(database.entity.insert(), values)
    await session.execute(
        database.outbox.insert(),
        {
            "event_id": event_id,
            "order_id": order_id,
            "topic": "integration",
            "payload": b"{}",
        },
    )
    await session.execute(
        database.inbox.insert(), {"consumer_name": "integration", "event_id": event_id}
    )
    return entity_id


def test_pool_recovers_after_a_connection_dies(database: DatabaseCase) -> None:
    with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runner:
        runner.run(assert_pool_recovery(database))


async def assert_pool_recovery(database: DatabaseCase) -> None:
    engine, sessions = database.create_database(database.url)
    observer, _ = database.create_database(database.url)
    try:
        async with sessions.begin() as session:
            previous_pid = await session.scalar(text("SELECT pg_backend_pid()"))
        async with observer.connect() as connection:
            assert (
                await connection.scalar(
                    text("SELECT pg_terminate_backend(:pid, 5000)"),
                    {"pid": previous_pid},
                )
                is True
            )
        async with sessions.begin() as session:
            assert await session.scalar(text("SELECT pg_backend_pid()")) != previous_pid
            assert await session.scalar(text("SELECT 42")) == 42
    finally:
        await observer.dispose()
        await engine.dispose()
