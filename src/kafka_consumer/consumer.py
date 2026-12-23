"""Валидация записей Kafka и подтверждение смещений после коммита сервиса."""

import asyncio
import logging
from collections.abc import Awaitable, Callable, Collection
from dataclasses import dataclass
from time import perf_counter
from typing import cast

from aiokafka import AIOKafkaConsumer, ConsumerRebalanceListener, TopicPartition
from aiokafka.errors import KafkaError
from aiokafka.structs import ConsumerRecord
from pydantic import ValidationError
from sqlalchemy.exc import SQLAlchemyError

from event_contracts.codec import decode_event, event_key
from event_contracts.schemas import Event
from service_runtime.database import (
    DatabaseBackoff,
    is_database_unavailable,
    wait_or_stop,
)

CONSUMER_STOP_TIMEOUT = 5.0
OFFSET_COMMIT_TIMEOUT = 5.0
FETCH_POLL_SECONDS = 0.25
logger = logging.getLogger(__name__)

type ProcessEvent = Callable[[Event], Awaitable[None]]
type EventRecord = ConsumerRecord[bytes | None, bytes | None]


@dataclass(slots=True)
class ConsumerReadiness:
    ready: bool = False


class OwnershipLost(Exception):
    """Назначение партиций, в рамках которого была прочитана запись, устарело."""


class ConsumerShutdownError(RuntimeError):
    """Потребитель Kafka не завершил локальную остановку."""


class BlockPartition(Exception):
    """Для продвижения партиции запись требует вмешательства."""


class Assignment(ConsumerRebalanceListener):
    def __init__(self, readiness: ConsumerReadiness) -> None:
        self.readiness = readiness
        self._retired = False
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
            # Отмена прекращает повторы. Уже сформированный защищенный запрос aiokafka
            # сохраняет исходное поколение, поэтому брокер отклонит его при смене поколения.
            self.pending_commit.cancel()

    def on_partitions_assigned(self, assigned: Collection[TopicPartition]) -> None:
        if self._retired:
            return
        self.epoch = object()
        self.partitions = set(assigned)
        self.readiness.ready = True

    def retire(self) -> None:
        self._retired = True
        self.on_partitions_revoked(self.partitions)

    def require(self, partition: TopicPartition, epoch: object) -> None:
        if self.epoch is not epoch or partition not in self.partitions:
            raise OwnershipLost


def create_consumer(address: str, *, group_id: str, client_id: str) -> AIOKafkaConsumer:
    # В aiokafka 0.15 клиентский API не имеет аннотаций типов.
    return AIOKafkaConsumer(  # type: ignore[no-untyped-call]
        bootstrap_servers=address,
        group_id=group_id,
        client_id=client_id,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        request_timeout_ms=5000,
    )


class EventConsumer:
    def __init__(
        self,
        consumer: AIOKafkaConsumer,
        process: ProcessEvent,
        readiness: ConsumerReadiness,
        *,
        topic: str,
    ) -> None:
        self.consumer = consumer
        self.process = process
        self.assignment = Assignment(readiness)
        self.topic = topic
        consumer.subscribe([topic], listener=self.assignment)  # type: ignore[no-untyped-call]

    async def consume_one(self, stopping: asyncio.Event | None = None) -> bool:
        deadline = asyncio.timeout(None if stopping is None else FETCH_POLL_SECONDS)
        try:
            async with deadline:
                record = cast(EventRecord, await self.consumer.getone())
        except TimeoutError:
            if deadline.expired():
                return False
            raise
        if stopping is not None and stopping.is_set():
            return False
        partition = TopicPartition(record.topic, record.partition)
        epoch = self.assignment.epoch
        self.assignment.require(partition, epoch)
        if record.topic != self.topic or record.value is None:
            self._block(record, partition, "invalid topic or missing value")
            return False
        try:
            event = decode_event(record.value)
        except ValidationError:
            self._block(record, partition, "invalid event envelope")
            return False
        if record.key != event_key(event):
            self._block(record, partition, "invalid event key", event)
            return False

        context = self._context(record, event)
        logger.debug("Kafka event received", extra=context)
        try:
            await self.process(event)
        except BlockPartition as error:
            self.assignment.require(partition, epoch)
            self._block(record, partition, str(error), event)
            return False
        except SQLAlchemyError:
            logger.debug(
                "Event transaction failed",
                extra=context,
                exc_info=True,
            )
            raise
        try:
            self.assignment.require(partition, epoch)
            committed_offset = record.offset + 1
            started = perf_counter()
            await self._commit(partition, committed_offset)
            self.assignment.require(partition, epoch)
        except KafkaError, TimeoutError, OwnershipLost:
            logger.warning(
                "Event committed without a confirmed Kafka offset",
                extra=context,
                exc_info=True,
            )
            raise
        logger.debug(
            "Kafka offset committed",
            extra={
                **context,
                "committed_offset": committed_offset,
                "duration_ms": round((perf_counter() - started) * 1000, 3),
            },
        )
        return True

    def _block(
        self,
        record: EventRecord,
        partition: TopicPartition,
        reason: str,
        event: Event | None = None,
    ) -> None:
        self.consumer.pause(partition)  # type: ignore[no-untyped-call]
        self.assignment.readiness.ready = False
        logger.error(
            "Event blocked its partition",
            extra={**self._context(record, event), "reason": reason},
        )

    @staticmethod
    def _context(record: EventRecord, event: Event | None) -> dict[str, object]:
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
            async with asyncio.timeout(OFFSET_COMMIT_TIMEOUT):
                await self.consumer.commit({partition: offset})  # type: ignore[no-untyped-call]
        except (KafkaError, TimeoutError) as error:
            return error
        return None


def _observe_late_stop(stop: asyncio.Task[None]) -> None:
    if not stop.cancelled():
        stop.exception()


async def _stop_consumer(
    consumer: AIOKafkaConsumer, cancellation: asyncio.CancelledError | None
) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + CONSUMER_STOP_TIMEOUT
    stop = asyncio.create_task(consumer.stop())  # type: ignore[no-untyped-call]
    try:
        # Отдельное ожидание сохраняет дедлайн, даже если stop подавит отмену.
        while True:
            try:
                await asyncio.wait((stop,), timeout=max(0.0, deadline - loop.time()))
                break
            except asyncio.CancelledError as error:
                cancellation = error
        if not stop.done():
            stop.add_done_callback(_observe_late_stop)
            stop.cancel()
            raise ConsumerShutdownError("Kafka consumer stop timed out")
        try:
            stop.result()
        except (Exception, asyncio.CancelledError) as error:
            raise ConsumerShutdownError("Kafka consumer stop failed") from error
    except ConsumerShutdownError:
        if cancellation is not None:
            logger.exception("Kafka consumer stop failed during cancellation")
        raise
    finally:
        if cancellation is not None:
            raise cancellation


async def run_consumer(
    create_session: Callable[[], EventConsumer], stopping: asyncio.Event | None = None
) -> None:
    backoff = DatabaseBackoff()
    while stopping is None or not stopping.is_set():
        session = create_session()
        consumer = session.consumer
        cancellation = None
        try:
            await consumer.start()  # type: ignore[no-untyped-call]
            while stopping is None or not stopping.is_set():
                if await session.consume_one(stopping):
                    backoff.reset()
        except asyncio.CancelledError as error:
            cancellation = error
            raise
        except SQLAlchemyError as error:
            if not is_database_unavailable(error):
                raise
            reason = None
        except (KafkaError, TimeoutError, OwnershipLost) as error:
            reason = type(error).__name__
        else:
            return
        finally:
            session.assignment.retire()
            await _stop_consumer(consumer, cancellation)
        if stopping is not None and stopping.is_set():
            return
        if reason is None:
            await backoff.wait(stopping, logger, "Consumer database unavailable")
            continue
        logger.warning(
            "Consumer will rejoin from the confirmed position",
            extra={"reason": reason},
        )
        await wait_or_stop(0.25, stopping)
