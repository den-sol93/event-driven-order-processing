"""HTTP-эндпоинты и управление ресурсами Order Service."""

import asyncio
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Annotated
from uuid import UUID

from fastapi import FastAPI, HTTPException, Path, status
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import URL, select
from sqlalchemy.exc import SQLAlchemyError

from order_service.application import Currency, Order, OrderService
from order_service.consumer import ORDER_GROUP, run_result_consumer
from order_service.payment_results import ApplyPaymentResult
from order_service.persistence import create_database, outbox
from order_service.repository import postgres_transactions
from order_service.result_repository import postgres_result_transactions
from outbox_publisher.runtime import run_publisher
from service_runtime.http import health
from service_runtime.lifecycle import Lifecycle, Worker

logger = logging.getLogger(__name__)

OrderId = Annotated[
    str,
    Path(
        pattern=r"^[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}$",
        json_schema_extra={"format": "uuid"},
    ),
]


class CreateOrderRequest(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")

    amount_minor: Annotated[int, Field(gt=0, le=9_223_372_036_854_775_807)]
    currency: Currency


def create_app(
    database_url: URL, kafka_bootstrap_servers: str | None = None
) -> FastAPI:
    engine, sessions = create_database(database_url)
    service = OrderService(postgres_transactions(sessions))
    results = ApplyPaymentResult(postgres_result_transactions(sessions, ORDER_GROUP))
    lifecycle = Lifecycle()
    workers: list[Worker] = []
    if kafka_bootstrap_servers:
        workers = [
            lambda: run_publisher(
                sessions, outbox, kafka_bootstrap_servers, lifecycle.stopping
            ),
            lambda: run_result_consumer(
                kafka_bootstrap_servers, results.apply, lifecycle.stopping
            ),
        ]

    async def check_database() -> None:
        async with asyncio.timeout(5), engine.connect() as connection:
            await connection.execute(select(1))

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        try:
            async with lifecycle.running(check_database, workers):
                yield
        finally:
            await engine.dispose()

    app = FastAPI(title="Order Service", lifespan=lifespan)
    app.state.lifecycle = lifecycle
    app.add_api_route("/health", health, methods=["GET"])

    @app.get("/ready")
    async def readiness() -> dict[str, str]:
        if not lifecycle.ready:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Order Service unavailable",
            )
        try:
            await check_database()
        except (SQLAlchemyError, TimeoutError) as error:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Orders database unavailable",
            ) from error
        if not lifecycle.ready:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Order Service unavailable",
            )
        return {"status": "ready"}

    @app.post("/orders", status_code=status.HTTP_201_CREATED)
    async def create_order(request: CreateOrderRequest) -> Order:
        logger.debug("Create order HTTP request received")
        if lifecycle.stopping.is_set():
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Order Service unavailable",
            )
        return await service.create_order(request.amount_minor, request.currency)

    @app.get("/orders/{order_id}")
    async def get_order(order_id: OrderId) -> Order:
        order = await service.get_order(UUID(order_id))
        if order is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND, detail="Order not found"
            )
        return order

    return app
