"""Проверки совместимости с PostgreSQL для обоих сервисов."""

import asyncio

import pytest
from conftest import stand_database_url
from sqlalchemy import URL, text
from sqlalchemy.ext.asyncio import create_async_engine
from testcontainers.compose import DockerCompose


@pytest.mark.parametrize("role", ["orders", "payments"])
def test_postgres_connection(stand: DockerCompose, role: str) -> None:
    with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runner:
        runner.run(assert_database_identity(stand_database_url(stand, role), role))


async def assert_database_identity(url: URL, role: str) -> None:
    async with asyncio.timeout(15):
        engine = create_async_engine(url, connect_args={"connect_timeout": 5})
        try:
            async with engine.connect() as conn:
                row = (
                    await conn.execute(text("SELECT current_database(), current_user"))
                ).one()
                assert tuple(row) == (role, role)
        finally:
            await engine.dispose()
