"""Consume orders sequentially and confirm offsets after the Payments DB commit."""

import asyncio
import logging
from collections.abc import Awaitable, Callable, Collection
from dataclasses import dataclass
from typing import cast

from aiokafka import AIOKafkaConsumer, ConsumerRebalanceListener, TopicPartition
from aiokafka.errors import KafkaError
from aiokafka.structs import ConsumerRecord
from pydantic import ValidationError
from sqlalchemy.exc import SQLAlchemyError

from event_contracts.codec import ORDERS_TOPIC, decode_event, event_key
from event_contracts.schemas import Event, OrderCreated
from payment_service.application import OrderRequest

PAYMENT_GROUP = "payment-service.v1"
logger = logging.getLogger(__name__)

type ProcessOrder = Callable[[OrderRequest], Awaitable[None]]
type OrderRecord = ConsumerRecord[bytes | None, bytes | None]


@dataclass(slots=True)
class ConsumerReadiness:
    ready: bool = False


class OwnershipLost(Exception):
    """The record no longer belongs to the assignment under which it was read."""


class Assignment(ConsumerRebalanceListener):
    def __init__(self, readiness: ConsumerReadiness) -> None:
        self.readiness = readiness
        self.epoch = object()
        self.partitions: set[TopicPartition] = set()
        self.pending_commit: asyncio.Task[KafkaError | TimeoutError | None] | None = (
            None
        )

    def on_partitions_revoked(self, revoked: Collection[TopicPartition]) -> None:
        self.epoch = object()
        self.partitions.clear()
        self.readiness.ready = False
        if self.pending_commit is not None:
            # Stop the driver's commit retry loop before it can join a new generation.
            self.pending_commit.cancel()

    def on_partitions_assigned(self, assigned: Collection[TopicPartition]) -> None:
        self.epoch = object()
        self.partitions = set(assigned)
        self.readiness.ready = True

    def require(self, partition: TopicPartition, epoch: object) -> None:
        if self.epoch is not epoch or partition not in self.partitions:
            raise OwnershipLost


def create_consumer(
    address: str, *, group_id: str = PAYMENT_GROUP, client_id: str = PAYMENT_GROUP
) -> AIOKafkaConsumer:
    # aiokafka 0.15 leaves client APIs untyped.
    return AIOKafkaConsumer(  # type: ignore[no-untyped-call]
        bootstrap_servers=address,
        group_id=group_id,
        client_id=client_id,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        request_timeout_ms=5000,
    )


class PaymentConsumer:
    def __init__(
        self,
        consumer: AIOKafkaConsumer,
        process: ProcessOrder,
        readiness: ConsumerReadiness,
        *,
        topic: str = ORDERS_TOPIC,
    ) -> None:
        self.consumer = consumer
        self.process = process
        self.assignment = Assignment(readiness)
        self.topic = topic
        consumer.subscribe([topic], listener=self.assignment)  # type: ignore[no-untyped-call]

    async def consume_one(self) -> None:
        record = cast(OrderRecord, await self.consumer.getone())
        partition = TopicPartition(record.topic, record.partition)
        epoch = self.assignment.epoch
        self.assignment.require(partition, epoch)
        if record.topic != self.topic or record.value is None:
            self._block(record, partition, "invalid topic or missing value")
            return
        try:
            event = decode_event(record.value)
        except ValidationError:
            self._block(record, partition, "invalid event envelope")
            return
        if not isinstance(event, OrderCreated) or record.key != event_key(event):
            self._block(record, partition, "invalid event type or key", event)
            return

        try:
            await self.process(
                OrderRequest(
                    event_id=event.event_id,
                    order_id=event.order_id,
                    correlation_id=event.correlation_id,
                    amount_minor=event.payload.amount_minor,
                    currency=event.payload.currency,
                )
            )
        except SQLAlchemyError:
            logger.warning(
                "Payment transaction failed", extra=self._context(record, event)
            )
            raise
        try:
            self.assignment.require(partition, epoch)
            await self._commit(partition, record.offset + 1)
            self.assignment.require(partition, epoch)
        except KafkaError, TimeoutError, OwnershipLost:
            logger.warning(
                "Payment committed without a confirmed Kafka offset",
                extra=self._context(record, event),
            )
            raise

    def _block(
        self,
        record: OrderRecord,
        partition: TopicPartition,
        reason: str,
        event: Event | None = None,
    ) -> None:
        self.consumer.pause(partition)  # type: ignore[no-untyped-call]
        self.assignment.readiness.ready = False
        logger.error(
            "Order event blocked its partition",
            extra={**self._context(record, event), "reason": reason},
        )

    @staticmethod
    def _context(record: OrderRecord, event: Event | None) -> dict[str, object]:
        context: dict[str, object] = {
            "topic": record.topic,
            "partition": record.partition,
            "offset": record.offset,
        }
        if event is not None:
            context.update(
                event_id=str(event.event_id),
                order_id=str(event.order_id),
                correlation_id=str(event.correlation_id),
            )
        return context

    async def _commit(self, partition: TopicPartition, offset: int) -> None:
        error: KafkaError | TimeoutError | OwnershipLost | None
        async with asyncio.TaskGroup() as tasks:
            commit = tasks.create_task(self._send_offset(partition, offset))
            self.assignment.pending_commit = commit
            try:
                error = await asyncio.shield(commit)
            except asyncio.CancelledError:
                task = asyncio.current_task()
                assert task is not None
                if task.cancelling():
                    raise
                error = OwnershipLost()
            finally:
                self.assignment.pending_commit = None
        if error is not None:
            raise error

    async def _send_offset(
        self, partition: TopicPartition, offset: int
    ) -> KafkaError | TimeoutError | None:
        try:
            async with asyncio.timeout(5):
                await self.consumer.commit({partition: offset})  # type: ignore[no-untyped-call]
        except (KafkaError, TimeoutError) as error:
            return error
        return None


async def run_consumer(
    address: str, process: ProcessOrder, readiness: ConsumerReadiness
) -> None:
    while True:
        consumer = create_consumer(address)
        session = PaymentConsumer(consumer, process, readiness)
        try:
            await consumer.start()  # type: ignore[no-untyped-call]
            while True:
                await session.consume_one()
        except (KafkaError, SQLAlchemyError, TimeoutError, OwnershipLost) as error:
            logger.warning(
                "Payment consumer will rejoin from the confirmed position",
                extra={"reason": type(error).__name__},
            )
        finally:
            readiness.ready = False
            try:
                async with asyncio.timeout(5):
                    await consumer.stop()  # type: ignore[no-untyped-call]
            except (KafkaError, TimeoutError) as error:
                logger.warning(
                    "Payment consumer stop failed",
                    extra={"reason": type(error).__name__},
                )
            finally:
                readiness.ready = False
        await asyncio.sleep(0.25)
