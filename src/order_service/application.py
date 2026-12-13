"""Создание и получение заказа через порт транзакций."""

import logging
from collections.abc import Callable
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from datetime import UTC, datetime
from time import perf_counter
from typing import Literal, Protocol
from uuid import UUID, uuid4

type Currency = Literal["RUB", "USD", "EUR"]
type OrderStatus = Literal["pending_payment", "paid", "payment_failed"]

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class Order:
    order_id: UUID
    correlation_id: UUID
    amount_minor: int
    currency: Currency
    status: OrderStatus
    created_at: datetime


class OrderTransaction(Protocol):
    async def add_order(self, order: Order) -> None: ...

    async def add_order_created(self, order: Order, event_id: UUID) -> None: ...

    async def get_order(self, order_id: UUID) -> Order | None: ...


type OrderTransactions = Callable[[], AbstractAsyncContextManager[OrderTransaction]]


class OrderService:
    def __init__(self, transactions: OrderTransactions) -> None:
        self._transactions = transactions

    async def create_order(self, amount_minor: int, currency: Currency) -> Order:
        order = Order(
            order_id=uuid4(),
            correlation_id=uuid4(),
            amount_minor=amount_minor,
            currency=currency,
            status="pending_payment",
            created_at=datetime.now(UTC),
        )
        event_id = uuid4()
        context = {
            "order_id": str(order.order_id),
            "event_id": str(event_id),
            "correlation_id": str(order.correlation_id),
        }
        started = perf_counter()
        async with self._transactions() as transaction:
            logger.debug("Order transaction started", extra=context)
            await transaction.add_order(order)
            await transaction.add_order_created(order, event_id)
        logger.debug(
            "Order transaction committed",
            extra={
                **context,
                "duration_ms": round((perf_counter() - started) * 1000, 3),
            },
        )
        logger.info("Order created", extra=context)
        return order

    async def get_order(self, order_id: UUID) -> Order | None:
        async with self._transactions() as transaction:
            return await transaction.get_order(order_id)
