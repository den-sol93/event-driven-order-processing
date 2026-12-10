"""Подписка Order Service на результаты оплаты."""

import asyncio
from collections.abc import Awaitable, Callable

from aiokafka import AIOKafkaConsumer

from event_contracts.codec import PAYMENTS_TOPIC
from event_contracts.schemas import Event, PaymentCompleted, PaymentFailed
from kafka_consumer import consumer as kafka
from order_service.payment_results import PaymentResult, UnknownOrder

ORDER_GROUP = "order-service.v1"

type ApplyResult = Callable[[PaymentResult], Awaitable[None]]


class OrderResultConsumer(kafka.EventConsumer):
    def __init__(
        self,
        consumer: AIOKafkaConsumer,
        apply: ApplyResult,
        readiness: kafka.ConsumerReadiness,
        *,
        topic: str = PAYMENTS_TOPIC,
    ) -> None:
        async def process_event(event: Event) -> None:
            if not isinstance(event, (PaymentCompleted, PaymentFailed)):
                raise kafka.BlockPartition("expected a payment result")
            try:
                await apply(
                    PaymentResult(
                        event_id=event.event_id,
                        order_id=event.order_id,
                        correlation_id=event.correlation_id,
                        status="paid"
                        if isinstance(event, PaymentCompleted)
                        else "payment_failed",
                    )
                )
            except UnknownOrder as error:
                raise kafka.BlockPartition("order not found") from error

        super().__init__(consumer, process_event, readiness, topic=topic)


async def run_result_consumer(
    address: str, apply: ApplyResult, stopping: asyncio.Event | None = None
) -> None:
    readiness = kafka.ConsumerReadiness()
    await kafka.run_consumer(
        lambda: OrderResultConsumer(
            kafka.create_consumer(address, group_id=ORDER_GROUP, client_id=ORDER_GROUP),
            apply,
            readiness,
        ),
        stopping,
    )
