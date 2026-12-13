"""Проверки HTTP-контракта Order Service с PostgreSQL при отключенной Kafka."""

import asyncio
import logging
import socket
import time
from datetime import datetime
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient
from httpx2 import AsyncClient
from sqlalchemy import URL, create_engine, func, select, text
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool
from uvicorn import Config, Server

from event_contracts.codec import ORDERS_TOPIC, decode_event
from event_contracts.schemas import OrderCreated
from order_service.http import create_app
from order_service.persistence import orders, outbox

ORDER_DATA = {"amount_minor": 1250, "currency": "EUR"}
LOOP_OPTIONS = {"loop_factory": asyncio.SelectorEventLoop}


def test_order_api_with_publisher_and_kafka_offline(orders_database: URL) -> None:
    observer = create_engine(orders_database, poolclass=NullPool)
    try:
        with socket.socket() as offline:
            offline.bind(("127.0.0.1", 0))
            address = f"127.0.0.1:{offline.getsockname()[1]}"
            app = create_app(orders_database, address)
            with TestClient(app, backend_options=LOOP_OPTIONS) as client:
                assert client.get("/ready").status_code == 200
                first_order = client.post("/orders", json=ORDER_DATA)
                assert first_order.status_code == 201
                order_id = UUID(first_order.json()["order_id"])
                with observer.connect() as connection:
                    deadline = time.monotonic() + 10
                    while True:
                        entry = (
                            connection.execute(
                                select(outbox).where(outbox.c.order_id == order_id)
                            )
                            .mappings()
                            .one()
                        )
                        if entry.attempts > 0:
                            break
                        assert time.monotonic() < deadline, (
                            "publisher did not record retry"
                        )
                        time.sleep(0.02)
                    assert entry.published_at is None
                    assert entry.payload
                assert client.get("/ready").status_code == 200
                assert client.post("/orders", json=ORDER_DATA).status_code == 201
    finally:
        observer.dispose()


def test_order_round_trip_without_kafka(orders_database: URL) -> None:
    observer = create_engine(orders_database, poolclass=NullPool)
    try:
        with TestClient(
            create_app(orders_database), backend_options=LOOP_OPTIONS
        ) as client:
            assert client.get("/ready").status_code == 200
            response = client.post("/orders", json=ORDER_DATA)
            assert response.status_code == 201
            data = response.json()
            order_id = UUID(data["order_id"])
            correlation_id = UUID(data["correlation_id"])
            assert data["status"] == "pending_payment"

            with observer.connect() as connection:
                order = (
                    connection.execute(select(orders).where(orders.c.id == order_id))
                    .mappings()
                    .one()
                )
                message = (
                    connection.execute(
                        select(outbox).where(outbox.c.order_id == order_id)
                    )
                    .mappings()
                    .one()
                )
            event = decode_event(message["payload"])
            assert isinstance(event, OrderCreated)
            assert order["status"] == "pending_payment"
            assert order["amount_minor"] == event.payload.amount_minor == 1250
            assert order["currency"] == event.payload.currency == "EUR"
            assert order["correlation_id"] == event.correlation_id == correlation_id
            assert (
                order["created_at"]
                == event.occurred_at
                == datetime.fromisoformat(data["created_at"])
            )
            assert event.order_id == message["order_id"] == order_id
            assert event.event_id == message["event_id"]
            assert len({order_id, correlation_id, event.event_id}) == 3
            assert message["topic"] == ORDERS_TOPIC
            assert message["attempts"] == 0
            assert message["published_at"] is None
            assert client.get(f"/orders/{order_id}").json() == data
            assert client.get(f"/orders/{uuid4()}").status_code == 404
    finally:
        observer.dispose()


def test_shutdown_drains_a_request_waiting_for_outbox(orders_database: URL) -> None:
    asyncio.run(
        assert_shutdown_drains_request(orders_database),
        loop_factory=asyncio.SelectorEventLoop,
    )


async def assert_shutdown_drains_request(database_url: URL) -> None:
    observer = create_async_engine(database_url, poolclass=NullPool)
    server = Server(
        Config(create_app(database_url), lifespan="on", timeout_graceful_shutdown=5)
    )
    try:
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            port = listener.getsockname()[1]
            async with (
                asyncio.timeout(15),
                AsyncClient(base_url=f"http://127.0.0.1:{port}", timeout=10) as client,
                asyncio.TaskGroup() as tasks,
            ):
                tasks.create_task(server.serve(sockets=[listener]))
                try:
                    while not server.started:
                        await asyncio.sleep(0.02)
                    assert (await client.get("/ready")).status_code == 200
                    async with observer.begin() as blocker:
                        await blocker.execute(text("LOCK TABLE outbox IN SHARE MODE"))
                        request = tasks.create_task(
                            client.post("/orders", json=ORDER_DATA)
                        )
                        waiting_on_insert = text(
                            "SELECT EXISTS (SELECT FROM pg_locks "
                            "WHERE relation = 'outbox'::regclass "
                            "AND mode = 'RowExclusiveLock' AND NOT granted)"
                        )
                        while not await blocker.scalar(waiting_on_insert):
                            await asyncio.sleep(0.02)
                        assert not request.done()
                        assert (
                            await blocker.scalar(
                                select(func.count()).select_from(orders)
                            )
                            == 0
                        )
                        server.should_exit = True
                        while server.servers[0].is_serving():
                            await asyncio.sleep(0.02)
                        assert not request.done()
                    response = await request
                    assert response.status_code == 201
                    order_id = UUID(response.json()["order_id"])
                finally:
                    server.should_exit = True
        async with observer.connect() as connection:
            assert (
                await connection.scalar(
                    select(orders.c.status).where(orders.c.id == order_id)
                )
                == "pending_payment"
            )
            assert (
                await connection.scalar(
                    select(outbox.c.event_id).where(outbox.c.order_id == order_id)
                )
                is not None
            )
    finally:
        await observer.dispose()


@pytest.mark.parametrize(
    ("install_failure", "remove_failure"),
    [
        (
            ("ALTER TABLE outbox ADD CONSTRAINT reject_event CHECK (false)",),
            "ALTER TABLE outbox DROP CONSTRAINT reject_event",
        ),
        (
            (
                """
                CREATE FUNCTION reject_event() RETURNS trigger LANGUAGE plpgsql
                AS $$ BEGIN
                    RAISE check_violation USING MESSAGE = 'injected commit failure';
                END; $$
                """,
                """
                CREATE CONSTRAINT TRIGGER reject_event AFTER INSERT ON outbox
                DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
                EXECUTE FUNCTION reject_event()
                """,
            ),
            "DROP TRIGGER reject_event ON outbox",
        ),
    ],
    ids=["outbox-insert", "commit"],
)
def test_outbox_failure_rolls_back_order(
    orders_database: URL,
    install_failure: tuple[str, ...],
    remove_failure: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    observer = create_engine(orders_database, poolclass=NullPool)
    try:
        with observer.begin() as connection:
            for statement in install_failure:
                connection.exec_driver_sql(statement)
        with (
            TestClient(
                create_app(orders_database),
                backend_options=LOOP_OPTIONS,
                raise_server_exceptions=False,
            ) as client,
            caplog.at_level(logging.DEBUG, logger="order_service.application"),
        ):
            assert client.post("/orders", json=ORDER_DATA).status_code == 500
            assert "Order transaction started" in caplog.messages
            assert "Order transaction committed" not in caplog.messages
            assert "Order created" not in caplog.messages
            with observer.begin() as connection:
                assert connection.scalar(select(func.count()).select_from(orders)) == 0
                assert connection.scalar(select(func.count()).select_from(outbox)) == 0
                connection.exec_driver_sql(remove_failure)
            response = client.post("/orders", json=ORDER_DATA)
            assert response.status_code == 201
            (committed,) = [
                record
                for record in caplog.records
                if record.message == "Order transaction committed"
            ]
            assert vars(committed)["order_id"] == response.json()["order_id"]
            assert (
                vars(committed)["correlation_id"] == response.json()["correlation_id"]
            )
            with observer.connect() as connection:
                assert connection.scalar(select(func.count()).select_from(orders)) == 1
                assert connection.scalar(select(func.count()).select_from(outbox)) == 1
    finally:
        observer.dispose()
