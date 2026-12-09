"""Compose the publisher with one service's database and Kafka."""

import asyncio

from sqlalchemy import Table
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from outbox_publisher.application import OutboxPublisher, PublishPolicy
from outbox_publisher.kafka import KafkaSender
from outbox_publisher.postgres import PostgresOutbox


async def run_publisher(
    sessions: async_sessionmaker[AsyncSession],
    outbox: Table,
    bootstrap_servers: str,
    stopping: asyncio.Event | None = None,
) -> None:
    policy = PublishPolicy()
    sender = KafkaSender(bootstrap_servers, cleanup_timeout=policy.cleanup_timeout)
    publisher = OutboxPublisher(PostgresOutbox(sessions, outbox), sender, policy)
    try:
        await publisher.run(stopping)
    finally:
        await sender.close()
