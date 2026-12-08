"""Kafka producer with acknowledgement and bounded delivery attempts."""

import asyncio
from contextlib import suppress

from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError, KafkaTimeoutError, ProducerClosed

from outbox_publisher.application import PublishUnavailable


class KafkaSender:
    def __init__(self, bootstrap_servers: str) -> None:
        self._bootstrap_servers = bootstrap_servers
        self._producer: AIOKafkaProducer | None = None

    async def send(self, topic: str, key: bytes, payload: bytes) -> None:
        try:
            if self._producer is None:
                # aiokafka 0.15 leaves client constructors untyped.
                self._producer = AIOKafkaProducer(  # type: ignore[no-untyped-call]
                    bootstrap_servers=self._bootstrap_servers,
                    acks="all",
                    enable_idempotence=True,
                    request_timeout_ms=3000,
                )
                await self._producer.start()  # type: ignore[no-untyped-call]
            await self._producer.send_and_wait(topic, payload, key=key)  # type: ignore[no-untyped-call]
        except asyncio.CancelledError:
            await self._abort()
            raise
        except KafkaError as error:
            if not (
                error.retriable
                or isinstance(error, (KafkaTimeoutError, ProducerClosed))
            ):
                raise
            await self._abort()
            raise PublishUnavailable(type(error).__name__) from error

    async def _abort(self) -> None:
        # aiokafka 0.15 can retry idempotent batches indefinitely. Stop its
        # sender before resolving the waiters, since it can still requeue a batch.
        if self._producer is not None:
            with suppress(TimeoutError):
                async with asyncio.timeout(1):
                    await self._producer._sender.close()  # type: ignore[no-untyped-call]
            self._producer._message_accumulator.fail_all(ProducerClosed())  # type: ignore[no-untyped-call]
        await self.close()

    async def close(self) -> None:
        if self._producer is not None:
            producer, self._producer = self._producer, None
            await producer.stop()  # type: ignore[no-untyped-call]
