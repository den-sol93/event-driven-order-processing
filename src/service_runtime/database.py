"""Настройки подключения к PostgreSQL для сервисов и миграций."""

import asyncio
import logging
import os
from pathlib import Path
from typing import Literal

from psycopg import OperationalError
from psycopg.errors import ConnectionTimeout
from sqlalchemy import URL, make_url, select
from sqlalchemy.exc import ArgumentError, DBAPIError, SQLAlchemyError
from sqlalchemy.exc import TimeoutError as PoolTimeout
from sqlalchemy.ext.asyncio import AsyncEngine

from service_runtime.secrets import read_secret

type DatabaseRole = Literal["orders", "payments"]

CONNECTION_STATES = frozenset(
    {"08000", "08001", "08003", "08006", "08007", "57P01", "57P02", "57P03", "53300"}
)
LIBPQ_CONNECTION_ERRORS = (
    "connection refused",
    "connection reset by peer",
    "network is unreachable",
    "no route to host",
    "server closed the connection unexpectedly",
    "failed to resolve host",
)
LIBPQ_STARTUP_ERRORS = (
    "the database system is starting up",
    "the database system is shutting down",
    "the database system is not yet accepting connections",
)
DATABASE_RETRY_INITIAL = 0.5
DATABASE_RETRY_MAX = 8.0


def database_url(role: DatabaseRole) -> URL:
    prefix = role.upper()
    name = f"{prefix}_DATABASE_URL"
    try:
        url = make_url(os.environ[name])
    except ArgumentError, ValueError:
        raise ValueError(f"{name} содержит некорректный URL базы данных") from None
    secret_file = os.environ.get(f"{prefix}_DATABASE_PASSWORD_FILE")
    if secret_file is None:
        return url
    return url.set(password=read_secret(Path(secret_file)))


async def check_database(engine: AsyncEngine) -> None:
    async with asyncio.timeout(5), engine.connect() as connection:
        await connection.execute(select(1))


def is_database_unavailable(error: SQLAlchemyError) -> bool:
    """Распознаёт сбой доступа к ранее проверенной БД, включая разрыв при коммите."""
    if isinstance(error, PoolTimeout):
        return True
    if not isinstance(error, DBAPIError) or not isinstance(
        error.orig, OperationalError
    ):
        return False
    cause = error.orig
    if cause.sqlstate is not None:
        return cause.sqlstate in CONNECTION_STATES
    if error.connection_invalidated or isinstance(cause, ConnectionTimeout):
        return True
    # При ошибке подключения libpq может вернуть только текст, ещё без SQLSTATE.
    # Учётные данные, имя БД и схема проверяются отдельно при запуске и в SQL.
    message = str(cause).lower()
    if "fatal:" in message:
        return message.rsplit("fatal:", 1)[1].lstrip().startswith(LIBPQ_STARTUP_ERRORS)
    return any(indicator in message for indicator in LIBPQ_CONNECTION_ERRORS)


async def wait_or_stop(seconds: float, stopping: asyncio.Event | None) -> None:
    if stopping is None:
        await asyncio.sleep(seconds)
        return
    try:
        async with asyncio.timeout(seconds):
            await stopping.wait()
    except TimeoutError:
        pass


class DatabaseBackoff:
    def __init__(self) -> None:
        self.delay = DATABASE_RETRY_INITIAL

    def reset(self) -> None:
        self.delay = DATABASE_RETRY_INITIAL

    async def wait(
        self, stopping: asyncio.Event | None, logger: logging.Logger, action: str
    ) -> None:
        delay = self.delay
        self.delay = min(delay * 2, DATABASE_RETRY_MAX)
        logger.log(
            logging.WARNING if delay == DATABASE_RETRY_INITIAL else logging.DEBUG,
            action,
            extra={"delay_seconds": delay},
        )
        await wait_or_stop(delay, stopping)
