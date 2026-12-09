"""Проверки ограниченного асинхронного пула и фабрики транзакций обоих сервисов."""

from collections.abc import Callable

import pytest
from sqlalchemy import URL
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from sqlalchemy.pool import AsyncAdaptedQueuePool

from order_service.persistence import create_database as create_orders_database
from payment_service.persistence import create_database as create_payments_database


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "create_database", [create_orders_database, create_payments_database]
)
async def test_transaction_factory_creates_independent_sessions(
    create_database: Callable[
        [URL], tuple[AsyncEngine, async_sessionmaker[AsyncSession]]
    ],
) -> None:
    engine, sessions = create_database(
        URL.create("postgresql+psycopg", database="pytest")
    )
    try:
        assert isinstance(engine.pool, AsyncAdaptedQueuePool)
        assert engine.pool.size() == 5
        async with sessions.begin() as first, sessions.begin() as second:
            assert first is not second
            assert first.get_bind() is engine.sync_engine
            assert second.get_bind() is engine.sync_engine
            assert first.in_transaction()
            assert second.in_transaction()

        assert not first.in_transaction()
        assert not second.in_transaction()
    finally:
        await engine.dispose()
