"""Start the publisher for the Payment Service outbox."""

import asyncio
import os

from sqlalchemy import URL, make_url

from outbox_publisher.runtime import run_publisher
from payment_service.persistence import create_database, outbox


async def publish_payments(database_url: URL, bootstrap_servers: str) -> None:
    engine, sessions = create_database(database_url)
    try:
        await run_publisher(sessions, outbox, bootstrap_servers)
    finally:
        await engine.dispose()


def main() -> None:
    asyncio.run(
        publish_payments(
            make_url(os.environ["PAYMENTS_DATABASE_URL"]),
            os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        ),
        loop_factory=asyncio.SelectorEventLoop,
    )
