"""Проверки прикладной логики и HTTP-контракта Order Service."""

import asyncio
import logging
from datetime import datetime, timedelta
from threading import Event
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient
from psycopg.errors import AdminShutdown, UniqueViolation
from sqlalchemy import URL, Result
from sqlalchemy.exc import IntegrityError, OperationalError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, AsyncSession

from event_contracts.codec import ORDERS_TOPIC, decode_event
from event_contracts.schemas import OrderCreated
from order_service import http, main
from service_runtime.http import JsonLogFormatter

DB_URL = URL.create("postgresql+psycopg")
ORDER_REQUEST = {"amount_minor": 1250, "currency": "RUB"}


@pytest.fixture
def database(monkeypatch: pytest.MonkeyPatch) -> tuple[MagicMock, AsyncMock, MagicMock]:
    engine = MagicMock(spec=AsyncEngine)
    connection = MagicMock(spec=AsyncConnection)
    engine.connect.return_value.__aenter__.return_value = connection
    session = MagicMock(spec=AsyncSession)
    session.execute.return_value = MagicMock(spec=Result)
    sessions = MagicMock()
    sessions.begin.return_value.__aenter__.return_value = session
    monkeypatch.setattr(http, "create_database", lambda _: (engine, sessions))
    return engine, session.execute, sessions.begin


def test_create_and_get_orders(
    database: tuple[MagicMock, AsyncMock, MagicMock], caplog: pytest.LogCaptureFixture
) -> None:
    engine, execute, begin = database
    with TestClient(http.create_app(DB_URL)) as client, caplog.at_level(logging.INFO):
        assert client.get("/ready").json() == {"status": "ready"}
        response = client.post("/orders", json=ORDER_REQUEST)
        assert response.status_code == 201
        data = response.json()
        assert data["status"] == "pending_payment"
        assert data["amount_minor"] == 1250
        assert data["currency"] == "RUB"
        created_at = datetime.fromisoformat(data["created_at"])
        assert created_at.utcoffset() == timedelta(0)
        order_id, correlation_id = UUID(data["order_id"]), UUID(data["correlation_id"])
        order_insert, outbox_insert = [call.args[0] for call in execute.await_args_list]
        assert order_insert.table.name == "orders"
        assert outbox_insert.table.name == "outbox"
        values = outbox_insert.compile().params
        assert values["topic"] == ORDERS_TOPIC
        event = decode_event(values["payload"])
        assert isinstance(event, OrderCreated)
        assert event.order_id == order_id
        assert event.correlation_id == correlation_id
        assert event.occurred_at == created_at
        assert event.payload.model_dump() == ORDER_REQUEST
        assert len({order_id, correlation_id, event.event_id}) == 3
        assert {order_id.version, correlation_id.version, event.event_id.version} == {4}
        record = next(
            record for record in caplog.records if record.msg == "Order created"
        )
        assert record.__dict__["event_id"] == str(event.event_id)
        begin.return_value.__aexit__.assert_awaited_once_with(None, None, None)

        one_or_none = execute.return_value.mappings.return_value.one_or_none
        one_or_none.return_value = {
            "id": order_id,
            "correlation_id": correlation_id,
            "created_at": created_at,
            "status": "paid",
            **ORDER_REQUEST,
        }
        response = client.get(f"/orders/{order_id}")
        assert response.status_code == 200
        assert response.json() == {**data, "status": "paid"}
        assert execute.await_args is not None
        assert order_id in execute.await_args.args[0].compile().params.values()
        one_or_none.return_value = None
        assert client.get(f"/orders/{uuid4()}").status_code == 404
    engine.dispose.assert_awaited_once()


def test_order_debug_log_describes_the_committed_transaction(
    database: tuple[MagicMock, AsyncMock, MagicMock], caplog: pytest.LogCaptureFixture
) -> None:
    _, _, begin = database

    def finish_commit(*_: object) -> None:
        assert caplog.messages[-1] == "Order transaction started"
        assert "Order transaction committed" not in caplog.messages

    begin.return_value.__aexit__.side_effect = finish_commit
    with (
        TestClient(http.create_app(DB_URL)) as client,
        caplog.at_level(logging.DEBUG, logger="order_service"),
    ):
        response = client.post(
            "/orders",
            json=ORDER_REQUEST,
            headers={"Authorization": "Bearer secret-token"},
        )
    assert response.status_code == 201
    received, started, committed, _ = caplog.records
    assert received.message == "Create order HTTP request received"
    assert committed.message == "Order transaction committed"
    for field in ("order_id", "correlation_id"):
        assert vars(started)[field] == vars(committed)[field] == response.json()[field]
    assert UUID(vars(started)["event_id"]) == UUID(vars(committed)["event_id"])
    assert vars(committed)["duration_ms"] >= 0
    formatter = JsonLogFormatter("order-service")
    for record in caplog.records:
        line = formatter.format(record)
        assert all(
            sensitive not in line
            for sensitive in ("secret-token", "amount_minor", "RUB", "payload")
        )


@pytest.mark.parametrize(
    "body",
    [
        {},
        {"amount_minor": 1},
        {"currency": "USD"},
        *(
            {**ORDER_REQUEST, "amount_minor": value}
            for value in [
                0,
                -1,
                1.0,
                1.5,
                True,
                "1",
                None,
                2**63,
            ]
        ),
        *({**ORDER_REQUEST, "currency": value} for value in ["usd", "JPY", 1, None]),
        {**ORDER_REQUEST, "order_id": str(uuid4())},
    ],
)
def test_invalid_order(
    database: tuple[MagicMock, AsyncMock, MagicMock], body: dict[str, object]
) -> None:
    _, execute, begin = database
    with TestClient(http.create_app(DB_URL)) as client:
        assert client.post("/orders", json=body).status_code == 422
    begin.assert_not_called()
    execute.assert_not_awaited()


@pytest.mark.parametrize("order_id", ["bad-id", uuid4().hex, f"{{{uuid4()}}}"])
def test_invalid_uuid(
    database: tuple[MagicMock, AsyncMock, MagicMock], order_id: str
) -> None:
    _, _, begin = database
    with TestClient(http.create_app(DB_URL)) as client:
        assert client.get(f"/orders/{order_id}").status_code == 422
    begin.assert_not_called()


def test_validation_never_exposes_user_data(
    database: tuple[MagicMock, AsyncMock, MagicMock],
    caplog: pytest.LogCaptureFixture,
) -> None:
    _, _, begin = database
    marker = f"sensitive-{uuid4().hex}"
    with (
        TestClient(http.create_app(DB_URL)) as client,
        caplog.at_level(logging.DEBUG, logger="order_service"),
    ):
        requests = (
            (
                client.post(
                    "/orders", json={"amount_minor": marker, "currency": "RUB"}
                ),
                ["body", "amount_minor"],
                "int_type",
            ),
            (
                client.post("/orders", json={**ORDER_REQUEST, marker: marker}),
                ["body"],
                "extra_forbidden",
            ),
            (
                client.post(
                    "/orders",
                    content=f'{{"currency":"{marker}"',
                    headers={"Content-Type": "application/json"},
                ),
                ["body"],
                "json_invalid",
            ),
            (client.post("/orders", json=[marker]), ["body"], "invalid_request"),
            (
                client.get(f"/orders/{marker}"),
                ["path", "order_id"],
                "string_pattern_mismatch",
            ),
        )
        for reply, path, code in requests:
            assert reply.status_code == 422
            assert marker not in reply.text
            errors = reply.json()["detail"]
            assert len(errors) == 1
            assert errors[0]["loc"] == path and errors[0]["type"] == code
            assert set(errors[0]) == {"loc", "msg", "type"}
            assert errors[0]["msg"]
    begin.assert_not_called()
    assert all(
        marker not in record.getMessage() and record.exc_info is None
        for record in caplog.records
        if record.name.startswith(("order_service", "service_runtime", "uvicorn"))
    )


def test_openapi_documents_sanitized_validation_response(
    database: tuple[MagicMock, AsyncMock, MagicMock],
) -> None:
    with TestClient(http.create_app(DB_URL)) as client:
        spec = client.get("/openapi.json").json()
        for path, method in (("/orders", "post"), ("/orders/{order_id}", "get")):
            responses = spec["paths"][path][method]["responses"]
            schema = responses["422"]["content"]["application/json"]["schema"]
            assert schema["$ref"] == "#/components/schemas/ValidationResponse"
        issue = spec["components"]["schemas"]["ValidationIssue"]
        response = spec["components"]["schemas"]["ValidationResponse"]
        assert set(response["properties"]) == {"detail"}
        assert set(issue["properties"]) == {"loc", "msg", "type"}
        assert (
            not response["additionalProperties"] and not issue["additionalProperties"]
        )


@pytest.mark.parametrize("fail_during_commit", [False, True])
def test_commit_error(
    database: tuple[MagicMock, AsyncMock, MagicMock],
    caplog: pytest.LogCaptureFixture,
    fail_during_commit: bool,
) -> None:
    _, execute, begin = database
    error = RuntimeError("transaction failed")
    if fail_during_commit:
        begin.return_value.__aexit__.side_effect = error
    else:
        execute.side_effect = [None, error]
    with (
        TestClient(http.create_app(DB_URL), raise_server_exceptions=False) as client,
        caplog.at_level(logging.DEBUG, logger="order_service"),
    ):
        assert client.post("/orders", json=ORDER_REQUEST).status_code == 500
    assert execute.await_count == 2
    assert begin.return_value.__aexit__.await_args.args[1] is (
        None if fail_during_commit else error
    )
    assert "Order transaction started" in caplog.messages
    assert "Order transaction committed" not in caplog.messages
    assert "Order created" not in caplog.messages


def test_database_loss_and_recovery(
    database: tuple[MagicMock, AsyncMock, MagicMock],
) -> None:
    engine, _, _ = database
    check = engine.connect.return_value.__aenter__.return_value.execute
    with TestClient(http.create_app(DB_URL)) as client:
        check.side_effect = OperationalError(None, None, AdminShutdown())
        assert client.get("/ready").status_code == 503
        check.side_effect = TimeoutError
        assert client.get("/ready").json() == {"detail": "Orders database unavailable"}
        check.side_effect = None
        assert client.get("/ready").status_code == 200


def test_connection_loss_at_commit_does_not_retry_post(
    database: tuple[MagicMock, AsyncMock, MagicMock],
    caplog: pytest.LogCaptureFixture,
) -> None:
    _, execute, begin = database
    begin.return_value.__aexit__.side_effect = OperationalError(
        None, None, AdminShutdown("технические подробности подключения")
    )
    with TestClient(http.create_app(DB_URL)) as client:
        response = client.post("/orders", json=ORDER_REQUEST)
        assert response.status_code == 503
        assert response.json() == {"detail": "Orders database unavailable"}
        begin.assert_called_once()
        assert execute.await_count == 2
        assert "Order transaction committed" not in caplog.messages


def test_integrity_error_is_not_an_outage(
    database: tuple[MagicMock, AsyncMock, MagicMock],
) -> None:
    _, execute, _ = database
    execute.side_effect = IntegrityError(None, None, UniqueViolation())
    with TestClient(http.create_app(DB_URL), raise_server_exceptions=False) as client:
        assert client.post("/orders", json=ORDER_REQUEST).status_code == 500
    execute.assert_awaited_once()


def test_shutdown_withdraws_readiness_and_rejects_new_orders(
    database: tuple[MagicMock, AsyncMock, MagicMock],
) -> None:
    engine, execute, _ = database
    app = http.create_app(DB_URL)
    with TestClient(app) as client:
        check = engine.connect.return_value.__aenter__.return_value.execute
        check.side_effect = lambda _: app.state.lifecycle.stopping.set()
        assert client.get("/ready").status_code == 503
        assert client.get("/ready").status_code == 503
        # Запуск и проверка готовности, прерванная при остановке.
        assert check.await_count == 2
        assert client.get("/health").json() == {"status": "ok"}
        assert client.post("/orders", json=ORDER_REQUEST).status_code == 503
        execute.assert_not_awaited()


def test_startup_error_disposes_engine(
    database: tuple[MagicMock, AsyncMock, MagicMock],
) -> None:
    engine, _, _ = database
    engine.connect.return_value.__aenter__.side_effect = TimeoutError
    with pytest.raises(TimeoutError), TestClient(http.create_app(DB_URL)):
        pytest.fail("Order Service started without its database")
    engine.dispose.assert_awaited_once()


def test_console_entry_point(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ORDERS_DATABASE_URL", "postgresql+psycopg://localhost/orders")
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "broker:9092")
    monkeypatch.delenv("SERVICE_HOST", raising=False)
    app_factory = MagicMock()
    serve = MagicMock()
    monkeypatch.setattr(main, "create_app", app_factory)
    monkeypatch.setattr(main, "serve", serve)
    main.main()
    assert app_factory.call_args.args[0].database == "orders"
    assert app_factory.call_args.args[1] == "broker:9092"
    serve.assert_called_once_with(
        app_factory.return_value, "order-service", "127.0.0.1", 8000
    )


def test_shutdown_stops_both_workers_before_disposing_database(
    database: tuple[MagicMock, AsyncMock, MagicMock],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    engine, _, _ = database
    publishing, consuming = Event(), Event()
    stopped: set[str] = set()

    async def publish(_: object, __: object, ___: str, stopping: asyncio.Event) -> None:
        publishing.set()
        await stopping.wait()
        stopped.add("publisher")

    async def consume(_: str, __: object, stopping: asyncio.Event) -> None:
        consuming.set()
        await stopping.wait()
        stopped.add("consumer")

    def dispose() -> None:
        assert stopped == {"publisher", "consumer"}

    engine.dispose.side_effect = dispose
    worker = AsyncMock(side_effect=publish)
    monkeypatch.setattr(http, "run_publisher", worker)
    monkeypatch.setattr(http, "run_result_consumer", consume)
    with TestClient(http.create_app(DB_URL, "broker:9092")) as client:
        assert publishing.wait(timeout=5)
        assert consuming.wait(timeout=5)
        assert client.get("/ready").status_code == 200
    worker.assert_awaited_once()
    engine.dispose.assert_awaited_once()
