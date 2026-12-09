"""Проверки совместимости с PostgreSQL для обоих сервисов."""

import asyncio

import pytest
from sqlalchemy import URL, text
from sqlalchemy.ext.asyncio import create_async_engine
from testcontainers.compose import DockerCompose


@pytest.mark.parametrize("role", ["orders", "payments"])
def test_postgres_connection(stand: DockerCompose, role: str) -> None:
    port = stand.get_service_port(f"{role}-db", 5432)
    assert port is not None
    with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runner:
        runner.run(assert_database_identity("127.0.0.1", port, role))


async def assert_database_identity(host: str, port: int, role: str) -> None:
    async with asyncio.timeout(15):
        url = URL.create(
            "postgresql+psycopg",
            username=role,
            password=role,
            host=host,
            port=port,
            database=role,
        )
        engine = create_async_engine(url, connect_args={"connect_timeout": 5})
        try:
            async with engine.connect() as conn:
                row = (
                    await conn.execute(text("SELECT current_database(), current_user"))
                ).one()
                assert tuple(row) == (role, role)
        finally:
            await engine.dispose()
