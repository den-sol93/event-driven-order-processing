"""Адаптер PostgreSQL для транзакций с заказами."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from event_contracts.codec import encode_event, event_topic
from event_contracts.schemas import OrderCreated, OrderCreatedPayload
from order_service.application import Order, OrderTransaction, OrderTransactions
from order_service.persistence import orders, outbox


class PostgresOrderTransaction:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def add_order(self, order: Order) -> None:
        await self._session.execute(
            orders.insert().values(
                id=order.order_id,
                correlation_id=order.correlation_id,
                amount_minor=order.amount_minor,
                currency=order.currency,
                created_at=order.created_at,
                status=order.status,
            )
        )

    async def add_order_created(self, order: Order, event_id: UUID) -> None:
        event = OrderCreated(
            event_id=event_id,
            order_id=order.order_id,
            correlation_id=order.correlation_id,
            schema_version=1,
            occurred_at=order.created_at,
            event_type="order.created",
            payload=OrderCreatedPayload(
                amount_minor=order.amount_minor, currency=order.currency
            ),
        )
        await self._session.execute(
            outbox.insert().values(
                event_id=event_id,
                order_id=order.order_id,
                topic=event_topic(event),
                payload=encode_event(event),
                created_at=order.created_at,
            )
        )

    async def get_order(self, order_id: UUID) -> Order | None:
        result = await self._session.execute(
            select(orders).where(orders.c.id == order_id)
        )
        row = result.mappings().one_or_none()
        if row is None:
            return None
        return Order(
            order_id=row["id"],
            correlation_id=row["correlation_id"],
            amount_minor=row["amount_minor"],
            currency=row["currency"],
            status=row["status"],
            created_at=row["created_at"],
        )


def postgres_transactions(
    sessions: async_sessionmaker[AsyncSession],
) -> OrderTransactions:
    @asynccontextmanager
    async def transaction() -> AsyncIterator[OrderTransaction]:
        async with sessions.begin() as session:
            yield PostgresOrderTransaction(session)

    return transaction
