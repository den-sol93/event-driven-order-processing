"""Subscribe Payment Service to order.created messages."""

import asyncio
from collections.abc import Awaitable, Callable

from aiokafka import AIOKafkaConsumer

from event_contracts.codec import ORDERS_TOPIC
from event_contracts.schemas import Event, OrderCreated
from kafka_consumer import consumer as kafka
from payment_service.application import OrderRequest

PAYMENT_GROUP = "payment-service.v1"

type ProcessOrder = Callable[[OrderRequest], Awaitable[None]]


def create_consumer(
    address: str, *, group_id: str = PAYMENT_GROUP, client_id: str = PAYMENT_GROUP
) -> AIOKafkaConsumer:
    return kafka.create_consumer(address, group_id=group_id, client_id=client_id)


class PaymentConsumer(kafka.EventConsumer):
    def __init__(
        self,
        consumer: AIOKafkaConsumer,
        process: ProcessOrder,
        readiness: kafka.ConsumerReadiness,
        *,
        topic: str = ORDERS_TOPIC,
    ) -> None:
        async def process_event(event: Event) -> None:
            if not isinstance(event, OrderCreated):
                raise kafka.BlockPartition("expected order.created")
            await process(
                OrderRequest(
                    event_id=event.event_id,
                    order_id=event.order_id,
                    correlation_id=event.correlation_id,
                    amount_minor=event.payload.amount_minor,
                    currency=event.payload.currency,
                )
            )

        super().__init__(consumer, process_event, readiness, topic=topic)


async def run_consumer(
    address: str,
    process: ProcessOrder,
    readiness: kafka.ConsumerReadiness,
    stopping: asyncio.Event | None = None,
) -> None:
    await kafka.run_consumer(
        lambda: PaymentConsumer(create_consumer(address), process, readiness),
        stopping,
    )
