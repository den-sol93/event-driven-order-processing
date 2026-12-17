"""Проверки классификации отказов PostgreSQL и прерывания повторов."""

import asyncio
import logging
from unittest.mock import AsyncMock

import pytest
from psycopg import OperationalError
from psycopg.errors import (
    AdminShutdown,
    CannotConnectNow,
    ConnectionTimeout,
    InvalidPassword,
    UndefinedTable,
    UniqueViolation,
)
from sqlalchemy.exc import DBAPIError, SQLAlchemyError
from sqlalchemy.exc import TimeoutError as PoolTimeout

from service_runtime import database


@pytest.mark.parametrize(
    ("failure", "temporary"),
    [
        (PoolTimeout(), True),
        (SQLAlchemyError(), False),
        (DBAPIError(None, None, RuntimeError("ошибка программы")), False),
        (DBAPIError(None, None, AdminShutdown()), True),
        (DBAPIError(None, None, CannotConnectNow()), True),
        (DBAPIError(None, None, InvalidPassword(), connection_invalidated=True), False),
        (DBAPIError(None, None, UndefinedTable()), False),
        (DBAPIError(None, None, UniqueViolation()), False),
        (DBAPIError(None, None, ConnectionTimeout()), True),
        (DBAPIError(None, None, OperationalError(), connection_invalidated=True), True),
        (DBAPIError(None, None, OperationalError("connection refused")), True),
        (
            DBAPIError(
                None,
                None,
                OperationalError("FATAL: the database system is starting up"),
            ),
            True,
        ),
        (
            DBAPIError(
                None,
                None,
                OperationalError(
                    "connection refused\nFATAL: password authentication failed"
                ),
            ),
            False,
        ),
        (
            DBAPIError(None, None, OperationalError("unsupported connection option")),
            False,
        ),
    ],
)
def test_classifies_only_availability_errors(
    failure: SQLAlchemyError, temporary: bool
) -> None:
    assert database.is_database_unavailable(failure) is temporary


@pytest.mark.asyncio
async def test_backoff_caps_and_resets(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    wait = AsyncMock()
    monkeypatch.setattr(database, "wait_or_stop", wait)
    backoff = database.DatabaseBackoff()
    stopping = asyncio.Event()
    logger = logging.getLogger(__name__)
    with caplog.at_level(logging.DEBUG, logger=__name__):
        for _ in range(7):
            await backoff.wait(stopping, logger, "База недоступна")
        backoff.reset()
        await backoff.wait(stopping, logger, "База недоступна снова")
    assert [call.args for call in wait.await_args_list] == [
        (delay, stopping) for delay in (0.5, 1, 2, 4, 8, 8, 8, 0.5)
    ]
    assert [entry.levelname for entry in caplog.records] == [
        "WARNING",
        *["DEBUG"] * 6,
        "WARNING",
    ]


@pytest.mark.asyncio
async def test_stop_interrupts_wait_and_external_cancellation_propagates() -> None:
    stopping = asyncio.Event()
    async with asyncio.timeout(1):
        waiter = asyncio.create_task(database.wait_or_stop(60, stopping))
        await asyncio.sleep(0)
        stopping.set()
        await waiter
        cancelled = asyncio.create_task(database.wait_or_stop(60, asyncio.Event()))
        await asyncio.sleep(0)
        cancelled.cancel()
        with pytest.raises(asyncio.CancelledError):
            await cancelled
        await database.wait_or_stop(0, asyncio.Event())
