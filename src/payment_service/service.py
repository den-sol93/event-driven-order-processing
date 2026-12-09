"""Payment Service composition root and readiness endpoint."""

import asyncio
import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, status
from sqlalchemy import URL, make_url, select
from sqlalchemy.exc import SQLAlchemyError
from uvicorn import Config, Server

from kafka_consumer.consumer import ConsumerReadiness
from outbox_publisher.runtime import run_publisher
from payment_service.application import PaymentService
from payment_service.consumer import PAYMENT_GROUP, run_consumer
from payment_service.persistence import create_database, outbox
from payment_service.repository import postgres_transactions


def create_app(database_url: URL, bootstrap_servers: str) -> FastAPI:
    engine, sessions = create_database(database_url)
    state = ConsumerReadiness()
    service = PaymentService(postgres_transactions(sessions, PAYMENT_GROUP))

    async def check_database() -> None:
        async with asyncio.timeout(5), engine.connect() as connection:
            await connection.execute(select(1))

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        try:
            await check_database()
            async with asyncio.TaskGroup() as tasks:
                consumer = tasks.create_task(
                    run_consumer(bootstrap_servers, service.process, state)
                )
                publisher = tasks.create_task(
                    run_publisher(sessions, outbox, bootstrap_servers)
                )
                try:
                    yield
                finally:
                    consumer.cancel()
                    publisher.cancel()
        finally:
            await engine.dispose()

    app = FastAPI(title="Payment Service", lifespan=lifespan)

    @app.get("/ready")
    async def readiness() -> dict[str, str]:
        if not state.ready:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Payment consumer unavailable",
            )
        try:
            await check_database()
        except (SQLAlchemyError, TimeoutError) as error:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Payments database unavailable",
            ) from error
        return {"status": "ready"}

    return app


def main() -> None:
    app = create_app(
        make_url(os.environ["PAYMENTS_DATABASE_URL"]),
        os.environ["KAFKA_BOOTSTRAP_SERVERS"],
    )
    server = Server(
        Config(
            app,
            host="127.0.0.1",
            port=8001,
            lifespan="on",
            timeout_graceful_shutdown=10,
        )
    )
    asyncio.run(server.serve(), loop_factory=asyncio.SelectorEventLoop)
