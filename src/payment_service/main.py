"""Запуск издателя outbox для Payment Service."""

import asyncio
import os

from sqlalchemy import URL

from outbox_publisher.runtime import run_publisher
from payment_service.persistence import create_database, outbox
from service_runtime.database import check_database, database_url
from service_runtime.http import configure_logging


async def publish_payments(database_url: URL, bootstrap_servers: str) -> None:
    engine, sessions = create_database(database_url)
    try:
        await check_database(engine)
        await run_publisher(sessions, outbox, bootstrap_servers)
    finally:
        await engine.dispose()


def main() -> None:
    configure_logging("payment-service")
    asyncio.run(
        publish_payments(
            database_url("payments"),
            os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        ),
        loop_factory=asyncio.SelectorEventLoop,
    )
