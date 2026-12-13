"""Издатель Kafka с подтверждением доставки и ограниченным временем попытки."""

import asyncio
import logging
from contextlib import suppress
from math import inf

from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError, KafkaTimeoutError, ProducerClosed
from aiokafka.structs import RecordMetadata

from outbox_publisher.application import (
    DEFAULT_CLEANUP_TIMEOUT,
    PublishAck,
    PublishUnavailable,
)

logger = logging.getLogger(__name__)


class KafkaSender:
    def __init__(
        self,
        bootstrap_servers: str,
        *,
        cleanup_timeout: float = DEFAULT_CLEANUP_TIMEOUT,
    ) -> None:
        if not 0 < cleanup_timeout < inf:
            raise ValueError("Kafka cleanup timeout must be positive and finite")
        self._bootstrap_servers = bootstrap_servers
        self._cleanup_timeout = cleanup_timeout
        self._producer: AIOKafkaProducer | None = None

    async def send(self, topic: str, key: bytes, payload: bytes) -> PublishAck:
        try:
            if self._producer is None:
                # В aiokafka 0.15 конструкторы клиентов не имеют аннотаций типов.
                self._producer = AIOKafkaProducer(  # type: ignore[no-untyped-call]
                    bootstrap_servers=self._bootstrap_servers,
                    acks="all",
                    enable_idempotence=True,
                    request_timeout_ms=3000,
                )
                await self._producer.start()  # type: ignore[no-untyped-call]
            metadata: RecordMetadata = await self._producer.send_and_wait(  # type: ignore[no-untyped-call]
                topic, payload, key=key
            )
        except asyncio.CancelledError:
            try:
                await self.close()
            except Exception:
                logger.exception("Kafka producer cleanup failed during cancellation")
            raise
        except KafkaError as error:
            if not (
                error.retriable
                or isinstance(error, (KafkaTimeoutError, ProducerClosed))
            ):
                raise
            await self.close()
            raise PublishUnavailable(type(error).__name__) from error
        return PublishAck(metadata.partition, metadata.offset)

    async def close(self) -> None:
        if self._producer is not None:
            producer, self._producer = self._producer, None
            # Дожидаемся ограниченной по времени очистки даже при повторной отмене вызова.
            cleanup = asyncio.create_task(self._close_producer(producer))
            cancellation = None
            try:
                while not cleanup.done():
                    try:
                        await asyncio.shield(cleanup)
                    except asyncio.CancelledError as error:
                        cancellation = error
                cleanup.result()
            finally:
                if cancellation is not None:
                    raise cancellation

    async def _close_producer(self, producer: AIOKafkaProducer) -> None:
        started = asyncio.get_running_loop().time()
        deadline = started + self._cleanup_timeout
        try:
            async with asyncio.timeout_at(started + self._cleanup_timeout / 2):
                await producer.stop()  # type: ignore[no-untyped-call]
        except Exception as error:
            logger.warning("Kafka producer stop did not complete, forcing close")
            await self._force_close(
                producer, started + self._cleanup_timeout * 0.75, deadline
            )
            if not isinstance(error, (TimeoutError, KafkaError)):
                raise

    @staticmethod
    async def _force_close(
        producer: AIOKafkaProducer, sender_deadline: float, deadline: float
    ) -> None:
        # В aiokafka 0.15.0 нет публичного метода аварийной остановки. Метод stop()
        # помечает издателя закрытым и ждет отправки идемпотентных пакетов.
        # После сбоя ограниченного по времени stop() останавливаем отправитель,
        # затем завершаем ожидающие пакеты с ошибкой. Отправитель уже не сможет
        # вернуть их в очередь, а задача отправки внутри stop() разблокируется.
        try:
            with suppress(TimeoutError):
                async with asyncio.timeout_at(sender_deadline):
                    await producer._sender.close()  # type: ignore[no-untyped-call]
        finally:
            try:
                producer._message_accumulator.fail_all(ProducerClosed())  # type: ignore[no-untyped-call]
            finally:
                with suppress(TimeoutError):
                    async with asyncio.timeout_at(deadline):
                        await producer.client.close()  # type: ignore[no-untyped-call]
