"""Адаптер PostgreSQL для атомарной обработки платежей."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from uuid import UUID

from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from event_contracts.codec import encode_event, event_topic
from event_contracts.schemas import (
    Event,
    PaymentCompleted,
    PaymentCompletedPayload,
    PaymentFailed,
    PaymentFailedPayload,
)
from payment_service.application import (
    Payment,
    PaymentTransaction,
    PaymentTransactions,
)
from payment_service.persistence import outbox, payments, processed_events


class PostgresPaymentTransaction:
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

    async def add_payment(self, payment: Payment) -> bool:
        order = payment.order
        result = await self._session.execute(
            insert(payments)
            .values(
                id=payment.payment_id,
                order_id=order.order_id,
                correlation_id=order.correlation_id,
                amount_minor=order.amount_minor,
                currency=order.currency,
                status=payment.status,
                reason_code=payment.reason_code,
                created_at=payment.created_at,
            )
            .on_conflict_do_nothing(index_elements=[payments.c.order_id])
            .returning(payments.c.id)
        )
        return result.scalar_one_or_none() is not None

    async def add_result(self, payment: Payment, event_id: UUID) -> None:
        order = payment.order
        event: Event
        if payment.reason_code is None:
            event = PaymentCompleted(
                event_id=event_id,
                order_id=order.order_id,
                correlation_id=order.correlation_id,
                schema_version=1,
                occurred_at=payment.created_at,
                event_type="payment.completed",
                payload=PaymentCompletedPayload(payment_id=payment.payment_id),
            )
        else:
            event = PaymentFailed(
                event_id=event_id,
                order_id=order.order_id,
                correlation_id=order.correlation_id,
                schema_version=1,
                occurred_at=payment.created_at,
                event_type="payment.failed",
                payload=PaymentFailedPayload(
                    payment_id=payment.payment_id, reason_code=payment.reason_code
                ),
            )
        await self._session.execute(
            outbox.insert().values(
                event_id=event_id,
                order_id=order.order_id,
                topic=event_topic(event),
                payload=encode_event(event),
                created_at=payment.created_at,
            )
        )


def postgres_transactions(
    sessions: async_sessionmaker[AsyncSession], consumer_name: str
) -> PaymentTransactions:
    @asynccontextmanager
    async def transaction() -> AsyncIterator[PaymentTransaction]:
        async with sessions.begin() as session:
            yield PostgresPaymentTransaction(session, consumer_name)

    return transaction
