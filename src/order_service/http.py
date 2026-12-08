"""HTTP endpoints and resource ownership for Order Service."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Annotated
from uuid import UUID

from fastapi import FastAPI, HTTPException, Path, status
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import URL, select
from sqlalchemy.exc import SQLAlchemyError

from order_service.application import Currency, Order, OrderService
from order_service.persistence import create_database, outbox
from order_service.repository import postgres_transactions
from outbox_publisher.runtime import run_publisher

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

    async def check_database() -> None:
        async with asyncio.timeout(5), engine.connect() as connection:
            await connection.execute(select(1))

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        try:
            await check_database()
            async with asyncio.TaskGroup() as tasks:
                publisher = None
                if kafka_bootstrap_servers:
                    publisher = tasks.create_task(
                        run_publisher(sessions, outbox, kafka_bootstrap_servers)
                    )
                try:
                    yield
                finally:
                    if publisher is not None:
                        publisher.cancel()
        finally:
            await engine.dispose()

    app = FastAPI(title="Order Service", lifespan=lifespan)

    @app.get("/ready")
    async def readiness() -> dict[str, str]:
        try:
            await check_database()
        except (SQLAlchemyError, TimeoutError) as error:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Orders database unavailable",
            ) from error
        return {"status": "ready"}

    @app.post("/orders", status_code=status.HTTP_201_CREATED)
    async def create_order(request: CreateOrderRequest) -> Order:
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
