"""Адаптер PostgreSQL для атомарного применения результатов оплаты."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from order_service.application import OrderStatus
from order_service.payment_results import (
    ResultTransaction,
    ResultTransactions,
    TerminalStatus,
)
from order_service.persistence import orders, processed_events


class PostgresResultTransaction:
    def __init__(self, session: AsyncSession, consumer_name: str) -> None:
        self._session = session
        self._consumer_name = consumer_name

    async def record_processed(self, event_id: UUID) -> bool:
        result = await self._session.execute(
            insert(processed_events)
            .values(consumer_name=self._consumer_name, event_id=event_id)
            .on_conflict_do_nothing(
                index_elements=[
                    processed_events.c.consumer_name,
                    processed_events.c.event_id,
                ]
            )
            .returning(processed_events.c.event_id)
        )
        return result.scalar_one_or_none() is not None

    async def lock_status(self, order_id: UUID) -> OrderStatus | None:
        result = await self._session.execute(
            select(orders.c.status).where(orders.c.id == order_id).with_for_update()
        )
        status: OrderStatus | None = result.scalar_one_or_none()
        return status

    async def set_status(self, order_id: UUID, status: TerminalStatus) -> None:
        await self._session.execute(
            orders.update()
            .where(orders.c.id == order_id, orders.c.status == "pending_payment")
            .values(status=status)
        )


def postgres_result_transactions(
    sessions: async_sessionmaker[AsyncSession], consumer_name: str
) -> ResultTransactions:
    @asynccontextmanager
    async def transaction() -> AsyncIterator[ResultTransaction]:
        async with sessions.begin() as session:
            yield PostgresResultTransaction(session, consumer_name)

    return transaction
