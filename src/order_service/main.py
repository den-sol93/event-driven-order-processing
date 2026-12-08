"""Console entry point for Order Service."""

import asyncio
import os

from sqlalchemy import make_url
from uvicorn import Config, Server

from order_service.http import create_app


def main() -> None:
    app = create_app(
        make_url(os.environ["ORDERS_DATABASE_URL"]),
        os.environ.get("KAFKA_BOOTSTRAP_SERVERS"),
    )
    server = Server(
        Config(
            app,
            host="127.0.0.1",
            port=8000,
            lifespan="on",
            timeout_graceful_shutdown=10,
        )
    )
    asyncio.run(server.serve(), loop_factory=asyncio.SelectorEventLoop)
