"""Сборка компонентов и проверка готовности Payment Service."""

import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, status
from sqlalchemy import URL

from kafka_consumer.consumer import ConsumerReadiness
from outbox_publisher.runtime import run_publisher
from payment_service.application import PaymentService
from payment_service.consumer import PAYMENT_GROUP, run_consumer
from payment_service.persistence import create_database, outbox
from payment_service.repository import postgres_transactions
from service_runtime.database import check_database, database_url
from service_runtime.http import health, require_database_ready, serve
from service_runtime.lifecycle import Lifecycle, Worker


def create_app(database_url: URL, bootstrap_servers: str) -> FastAPI:
    engine, sessions = create_database(database_url)
    state = ConsumerReadiness()
    service = PaymentService(postgres_transactions(sessions, PAYMENT_GROUP))
    lifecycle = Lifecycle()
    workers: list[Worker] = [
        lambda: run_consumer(
            bootstrap_servers, service.process, state, lifecycle.stopping
        ),
        lambda: run_publisher(sessions, outbox, bootstrap_servers, lifecycle.stopping),
    ]

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        try:
            async with lifecycle.running(lambda: check_database(engine), workers):
                yield
        finally:
            await engine.dispose()

    app = FastAPI(title="Payment Service", lifespan=lifespan)
    app.state.lifecycle = lifecycle
    app.add_api_route("/health", health, methods=["GET"])

    @app.get("/ready")
    async def readiness() -> dict[str, str]:
        if not lifecycle.ready or not state.ready:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Payment consumer unavailable",
            )
        await require_database_ready(engine, "Payments database unavailable")
        if not lifecycle.ready or not state.ready:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Payment consumer unavailable",
            )
        return {"status": "ready"}

    return app


def main() -> None:
    app = create_app(
        database_url("payments"),
        os.environ["KAFKA_BOOTSTRAP_SERVERS"],
    )
    serve(app, "payment-service", os.environ.get("SERVICE_HOST", "127.0.0.1"), 8001)
