"""Payment simulation and idempotent application of an order request."""

import asyncio
import logging
from collections.abc import Awaitable, Callable
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Literal, Protocol
from uuid import UUID, uuid4

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class OrderRequest:
    event_id: UUID
    order_id: UUID
    correlation_id: UUID
    amount_minor: int
    currency: Literal["RUB", "USD", "EUR"]


@dataclass(frozen=True, slots=True)
class Payment:
    payment_id: UUID
    order: OrderRequest
    created_at: datetime
    reason_code: str | None

    @property
    def status(self) -> Literal["completed", "failed"]:
        return "completed" if self.reason_code is None else "failed"


class PaymentTransaction(Protocol):
    async def record_processed(self, event_id: UUID) -> bool: ...

    async def add_payment(self, payment: Payment) -> bool: ...

    async def add_result(self, payment: Payment, event_id: UUID) -> None: ...


type PaymentTransactions = Callable[[], AbstractAsyncContextManager[PaymentTransaction]]
type SimulatePayment = Callable[[UUID], Awaitable[str | None]]


async def simulate_payment(order_id: UUID) -> str | None:
    await asyncio.sleep(0)
    return "simulated_decline" if order_id.int % 2 else None


class PaymentService:
    def __init__(
        self,
        transactions: PaymentTransactions,
        simulate: SimulatePayment = simulate_payment,
    ) -> None:
        self._transactions = transactions
        self._simulate = simulate

    async def process(self, order: OrderRequest) -> None:
        async with self._transactions() as transaction:
            if not await transaction.record_processed(order.event_id):
                return
            reason = await self._simulate(order.order_id)
            payment = Payment(uuid4(), order, datetime.now(UTC), reason)
            if not await transaction.add_payment(payment):
                return
            result_event_id = uuid4()
            await transaction.add_result(payment, result_event_id)
        logger.info(
            "Payment result committed",
            extra={
                "order_id": str(order.order_id),
                "event_id": str(order.event_id),
                "correlation_id": str(order.correlation_id),
                "result_event_id": str(result_event_id),
            },
        )
