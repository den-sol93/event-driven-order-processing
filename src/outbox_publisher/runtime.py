"""Compose the publisher with one service's database and Kafka."""

from sqlalchemy import Table
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from outbox_publisher.application import OutboxPublisher, PublishPolicy
from outbox_publisher.kafka import KafkaSender
from outbox_publisher.postgres import PostgresOutbox


async def run_publisher(
    sessions: async_sessionmaker[AsyncSession], outbox: Table, bootstrap_servers: str
) -> None:
    sender = KafkaSender(bootstrap_servers)
    publisher = OutboxPublisher(
        PostgresOutbox(sessions, outbox), sender, PublishPolicy()
    )
    try:
        await publisher.run()
    finally:
        await sender.close()
