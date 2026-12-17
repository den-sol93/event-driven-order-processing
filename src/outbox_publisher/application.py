"""Публикация outbox и политика повторов, независимые от брокера."""

import asyncio
import logging
from dataclasses import dataclass
from math import inf
from time import perf_counter
from typing import Protocol
from uuid import UUID

from service_runtime.database import DatabaseBackoff

logger = logging.getLogger(__name__)

DEFAULT_CLEANUP_TIMEOUT = 2.0


class PublishUnavailable(Exception):
    """Брокер не подтвердил доставку, поэтому отправку события можно повторить."""


class OutboxDatabaseUnavailable(Exception):
    """Хранилище outbox временно недоступно."""


@dataclass(frozen=True, slots=True)
class OutboxMessage:
    event_id: UUID
    order_id: UUID
    correlation_id: UUID
    lease_token: UUID
    topic: str
    payload: bytes
    attempts: int


class OutboxStore(Protocol):
    async def claim(self, lease_seconds: float) -> OutboxMessage | None: ...

    async def mark_published(self, message: OutboxMessage) -> bool: ...

    async def reschedule(self, message: OutboxMessage, delay_seconds: int) -> bool: ...


class MessageSender(Protocol):
    async def send(self, topic: str, key: bytes, payload: bytes) -> PublishAck: ...


@dataclass(frozen=True, slots=True)
class PublishAck:
    partition: int
    offset: int


@dataclass(frozen=True, slots=True)
class PublishPolicy:
    lease_seconds: float = 30.0
    publish_timeout: float = 5.0
    idle_seconds: float = 0.25
    retry_min: int = 1
    retry_max: int = 30
    cleanup_timeout: float = DEFAULT_CLEANUP_TIMEOUT

    def __post_init__(self) -> None:
        if not 0 < self.publish_timeout:
            raise ValueError("publish timeout must be positive")
        if not 0 < self.cleanup_timeout:
            raise ValueError("cleanup timeout must be positive")
        if not 0 < self.lease_seconds < inf:
            raise ValueError("lease must be positive and finite")
        if not self.publish_timeout + self.cleanup_timeout < self.lease_seconds:
            raise ValueError("publish_timeout + cleanup_timeout must be below lease")
        if not 0 < self.idle_seconds < inf:
            raise ValueError("idle interval must be positive and finite")
        if not 0 < self.retry_min <= self.retry_max:
            raise ValueError("retry interval must be positive and at or below its cap")

    def retry_delay(self, attempts: int) -> int:
        exponent = min(attempts, self.retry_max.bit_length())
        return min(self.retry_max, self.retry_min << exponent)


class OutboxPublisher:
    def __init__(
        self, store: OutboxStore, sender: MessageSender, policy: PublishPolicy
    ) -> None:
        self._store = store
        self._sender = sender
        self._policy = policy

    async def publish_once(self) -> bool:
        message = await self._store.claim(self._policy.lease_seconds)
        if message is None:
            return False
        context = {
            "event_id": str(message.event_id),
            "order_id": str(message.order_id),
            "correlation_id": str(message.correlation_id),
            "topic": message.topic,
            "attempt": message.attempts + 1,
        }
        logger.debug("Outbox event claimed", extra=context)
        started = perf_counter()
        try:
            async with asyncio.timeout(self._policy.publish_timeout):
                logger.debug("Kafka send started", extra=context)
                ack = await self._sender.send(
                    message.topic,
                    str(message.order_id).encode("ascii"),
                    message.payload,
                )
        except (PublishUnavailable, TimeoutError) as error:
            delay = self._policy.retry_delay(message.attempts)
            retry = {
                **context,
                "attempt": message.attempts + 2,
                "reason": type(error).__name__,
                "delay_seconds": delay,
            }
            logger.debug("Outbox retry requested", extra=retry)
            recorded = await self._store.reschedule(message, delay)
            if recorded:
                logger.warning("Outbox retry scheduled", extra=retry)
        else:
            logger.debug(
                "Kafka ACK received",
                extra={
                    **context,
                    "partition": ack.partition,
                    "offset": ack.offset,
                    "duration_ms": round((perf_counter() - started) * 1000, 3),
                },
            )
            recorded = await self._store.mark_published(message)
            if recorded:
                logger.info("Outbox event published", extra=context)
        if not recorded:
            logger.warning("Outbox lease no longer owned", extra=context)
        return True

    async def run(self, stopping: asyncio.Event | None = None) -> None:
        backoff = DatabaseBackoff()
        while stopping is None or not stopping.is_set():
            try:
                published = await self.publish_once()
            except OutboxDatabaseUnavailable:
                # Новая итерация читает PostgreSQL, чтобы учесть возможный коммит.
                await backoff.wait(stopping, logger, "Outbox database unavailable")
                continue
            backoff.reset()
            if not published:
                await asyncio.sleep(self._policy.idle_seconds)
