"""Применение результатов оплаты и сохранение маркера в одной транзакции."""

import logging
from collections.abc import Callable
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from time import perf_counter
from typing import Literal, Protocol
from uuid import UUID

from order_service.application import OrderStatus

logger = logging.getLogger(__name__)

type TerminalStatus = Literal["paid", "payment_failed"]


@dataclass(frozen=True, slots=True)
class PaymentResult:
    event_id: UUID
    order_id: UUID
    correlation_id: UUID
    status: TerminalStatus


class UnknownOrder(Exception):
    """Результат относится к отсутствующему заказу."""


class ResultTransaction(Protocol):
    async def record_processed(self, event_id: UUID) -> bool: ...

    async def lock_status(self, order_id: UUID) -> OrderStatus | None: ...

    async def set_status(self, order_id: UUID, status: TerminalStatus) -> None: ...


type ResultTransactions = Callable[[], AbstractAsyncContextManager[ResultTransaction]]


class ApplyPaymentResult:
    def __init__(self, transactions: ResultTransactions) -> None:
        self._transactions = transactions

    async def apply(self, result: PaymentResult) -> None:
        context = {
            "order_id": str(result.order_id),
            "event_id": str(result.event_id),
            "correlation_id": str(result.correlation_id),
            "received_status": result.status,
        }
        started = perf_counter()
        async with self._transactions() as transaction:
            if not await transaction.record_processed(result.event_id):
                logger.debug("Duplicate payment event detected", extra=context)
                return
            current_status = await transaction.lock_status(result.order_id)
            if current_status is None:
                raise UnknownOrder(str(result.order_id))
            if current_status == "pending_payment":
                await transaction.set_status(result.order_id, result.status)
            elif current_status == result.status:
                return
        if current_status == "pending_payment":
            logger.debug(
                "Payment result applied to order",
                extra={
                    **context,
                    "duration_ms": round((perf_counter() - started) * 1000, 3),
                },
            )
        else:
            logger.warning(
                "Conflicting payment result ignored",
                extra={**context, "current_status": current_status},
            )
