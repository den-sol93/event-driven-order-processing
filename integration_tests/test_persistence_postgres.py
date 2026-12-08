"""Verify both migration histories and transaction behavior on PostgreSQL."""

import asyncio
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import cast
from uuid import UUID, uuid4

import pytest
from alembic import command
from alembic.config import Config
from psycopg.errors import CheckViolation, UniqueViolation
from sqlalchemy import URL, Table, create_engine, func, inspect, select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from sqlalchemy.pool import NullPool
from sqlalchemy.schema import CreateSchema, DropSchema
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

    schema = f"test_{uuid4().hex}"
    schema_url = url.update_query_dict({"options": f"-csearch_path={schema}"})
    admin = create_engine(url, poolclass=NullPool, connect_args={"connect_timeout": 5})
    try:
        with admin.begin() as connection:
            connection.execute(CreateSchema(schema))
        try:
            with pytest.MonkeyPatch.context() as env:
                env.setenv(
                    f"{role.upper()}_DATABASE_URL",
                    schema_url.render_as_string(hide_password=False),
                )
                command.upgrade(config, "head")
                yield DatabaseCase(
                    schema_url,
                    config,
                    entity,
                    module.outbox,
                    module.processed_events,
                    module.create_database,
                )
        finally:
            with admin.begin() as connection:
                connection.execute(DropSchema(schema, cascade=True))
    finally:
        admin.dispose()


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
    committed_event = uuid4()
    try:
        async with sessions.begin() as writer, engine.connect() as reader:
            committed = await write_changes(writer, database, committed_event)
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
                await reader.scalar(
                    select(database.outbox.c.event_id).where(
                        database.outbox.c.event_id == committed_event
                    )
                )
                == committed_event
            )
            assert (
                await reader.scalar(
                    select(database.inbox.c.event_id).where(
                        database.inbox.c.event_id == committed_event
                    )
                )
                == committed_event
            )
    finally:
        await engine.dispose()


def entity_values(entity: Table, entity_id: UUID, order_id: UUID) -> dict[str, object]:
    values: dict[str, object] = {
        "id": entity_id,
        "correlation_id": uuid4(),
        "amount_minor": 129900,
        "currency": "RUB",
    }
    if entity.name == "payments":
        values.update(order_id=order_id, status="completed")
    return values


async def write_changes(
    session: AsyncSession, database: DatabaseCase, event_id: UUID
) -> UUID:
    entity_id = uuid4()
    order_id = entity_id if database.entity.name == "orders" else uuid4()
    await session.execute(
        database.entity.insert(), entity_values(database.entity, entity_id, order_id)
    )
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


def test_cancellation_cleanup(database: DatabaseCase) -> None:
    with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runner:
        runner.run(assert_cancellation_cleanup(database))


async def assert_cancellation_cleanup(database: DatabaseCase) -> None:
    engine, sessions = database.create_database(database.url)
    event_id = uuid4()
    written: asyncio.Future[UUID] = asyncio.get_running_loop().create_future()

    async def write_before_commit() -> None:
        async with sessions.begin() as writer:
            written.set_result(await write_changes(writer, database, event_id))
            await asyncio.Event().wait()

    try:
        async with asyncio.timeout(15):
            async with asyncio.TaskGroup() as group:
                task = group.create_task(write_before_commit())
                entity_id = await written
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task

            async with engine.connect() as reader:
                for column, key in (
                    (database.entity.c.id, entity_id),
                    (database.outbox.c.event_id, event_id),
                    (database.inbox.c.event_id, event_id),
                ):
                    assert (
                        await reader.scalar(select(column).where(column == key)) is None
                    )

            async with sessions.begin() as writer:
                recovered_id = await write_changes(writer, database, uuid4())
            async with engine.connect() as reader:
                column = database.entity.c.id
                assert (
                    await reader.scalar(select(column).where(column == recovered_id))
                    == recovered_id
                )
    finally:
        await engine.dispose()


@pytest.mark.parametrize(
    ("field", "value", "orders_check", "payments_check"),
    [
        pytest.param(
            "amount_minor",
            0,
            "check_amount_minor_positive",
            "ck_payments_amount_positive",
            id="zero",
        ),
        pytest.param(
            "amount_minor",
            -1,
            "check_amount_minor_positive",
            "ck_payments_amount_positive",
            id="negative",
        ),
        pytest.param(
            "currency",
            "JPY",
            "check_currency_allowed",
            "ck_payments_currency_valid",
            id="currency",
        ),
        pytest.param(
            "status",
            "unknown",
            "check_status_allowed",
            "ck_payments_status_valid",
            id="status",
        ),
    ],
)
def test_entity_rejects_invalid_values(
    database: DatabaseCase,
    field: str,
    value: object,
    orders_check: str,
    payments_check: str,
) -> None:
    entity = database.entity
    values = entity_values(entity, uuid4(), uuid4()) | {field: value}
    expected = orders_check if entity.name == "orders" else payments_check
    assert_check_violation(database.url, entity, values, expected)


LEASE_TOKEN = UUID("8aab75c6-46ce-43ab-ad12-946bcf6cb120")
LEASE_EXPIRES = datetime(2099, 1, 1, tzinfo=UTC)
PUBLISHED_AT = datetime(2026, 12, 8, tzinfo=UTC)


@pytest.mark.parametrize(
    ("overrides", "orders_check", "payments_check"),
    [
        pytest.param(
            {"attempts": -1},
            "check_attempts_non_negative",
            "ck_outbox_attempts_non_negative",
            id="negative-attempts",
        ),
        pytest.param(
            {"lease_token": LEASE_TOKEN},
            "check_lease_token_expires_together",
            "ck_outbox_lease_consistency",
            id="token-without-expiry",
        ),
        pytest.param(
            {"lease_expires_at": LEASE_EXPIRES},
            "check_lease_token_expires_together",
            "ck_outbox_lease_consistency",
            id="expiry-without-token",
        ),
        pytest.param(
            {
                "lease_token": LEASE_TOKEN,
                "lease_expires_at": LEASE_EXPIRES,
                "published_at": PUBLISHED_AT,
            },
            "check_published_implies_lease_cleared",
            "ck_outbox_published_clears_lease",
            id="published-with-active-lease",
        ),
    ],
)
def test_outbox_rejects_invalid_state(
    database: DatabaseCase,
    overrides: dict[str, object],
    orders_check: str,
    payments_check: str,
) -> None:
    values = {
        "event_id": uuid4(),
        "order_id": uuid4(),
        "topic": "integration",
        "payload": b"{}",
    }
    expected = orders_check if database.entity.name == "orders" else payments_check
    assert_check_violation(database.url, database.outbox, values | overrides, expected)


@pytest.mark.parametrize("database", ["payments"], indirect=True)
@pytest.mark.parametrize(
    ("status", "reason", "expected"),
    [
        pytest.param(
            "failed",
            None,
            "ck_payments_reason_required_on_failure",
            id="failed-without-reason",
        ),
        pytest.param(
            "completed",
            "declined",
            "ck_payments_reason_required_on_failure",
            id="completed-with-reason",
        ),
        pytest.param(
            "failed",
            "Invalid reason",
            "ck_payments_reason_pattern",
            id="invalid-reason",
        ),
    ],
)
def test_payment_rejects_an_invalid_reason(
    database: DatabaseCase, status: str, reason: str | None, expected: str
) -> None:
    values = entity_values(database.entity, uuid4(), uuid4())
    values.update(status=status, reason_code=reason)
    assert_check_violation(database.url, database.entity, values, expected)


@pytest.mark.parametrize("database", ["payments"], indirect=True)
def test_payment_order_id_is_unique(database: DatabaseCase) -> None:
    engine = create_engine(database.url, poolclass=NullPool)
    try:
        order_id = uuid4()
        with pytest.raises(IntegrityError) as failure, engine.begin() as connection:
            # Different primary keys ensure only order_id can cause the conflict.
            connection.execute(
                database.entity.insert(),
                entity_values(database.entity, uuid4(), order_id),
            )
            connection.execute(
                database.entity.insert(),
                entity_values(database.entity, uuid4(), order_id),
            )
        assert isinstance(failure.value.orig, UniqueViolation)
        assert failure.value.orig.diag.constraint_name == "uq_payments_order_id"
    finally:
        engine.dispose()


def assert_check_violation(
    url: URL, table: Table, values: dict[str, object], expected: str
) -> None:
    engine = create_engine(url, poolclass=NullPool)
    try:
        with pytest.raises(IntegrityError) as failure, engine.begin() as connection:
            connection.execute(table.insert(), values)
        assert isinstance(failure.value.orig, CheckViolation)
        assert failure.value.orig.diag.constraint_name == expected
    finally:
        engine.dispose()
