"""Проверки решений об оплате, взаимодействия с Kafka и управления ресурсами."""

import asyncio
from threading import Event
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID, uuid4

import pytest
from aiokafka import TopicPartition
from aiokafka.errors import KafkaConnectionError
from fastapi.testclient import TestClient
from psycopg.errors import AdminShutdown, UniqueViolation
from sqlalchemy import URL, Result
from sqlalchemy.exc import IntegrityError, OperationalError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, AsyncSession

from event_contracts.codec import (
    ORDERS_TOPIC,
    PAYMENTS_TOPIC,
    decode_event,
    encode_event,
    event_key,
)
from event_contracts.schemas import (
    OrderCreated,
    PaymentCompleted,
    PaymentCompletedPayload,
    PaymentFailed,
)
from kafka_consumer import consumer as kafka
from kafka_consumer.consumer import (
    ConsumerReadiness,
    ConsumerShutdownError,
    OwnershipLost,
)
from payment_service import consumer, service
from payment_service.application import OrderRequest, PaymentService
from payment_service.consumer import PaymentConsumer
from payment_service.repository import postgres_transactions

PARTITION = TopicPartition(ORDERS_TOPIC, 2)


@pytest.fixture
def order_event() -> OrderCreated:
    return OrderCreated.model_validate_json(
        '{"event_id":"4edcf930-8083-4276-90f2-4ac32fa34b5b",'
        '"order_id":"128df326-2a7f-4bb7-ac24-9f4f9b911e75",'
        '"correlation_id":"d0bff12c-0230-4b79-bc01-7ccc4b26ba42",'
        '"occurred_at":"2026-12-09T01:02:03Z",'
        '"event_type":"order.created","schema_version":1,'
        '"payload":{"amount_minor":1000,"currency":"RUB"}}'
    )


def order_request(event: OrderCreated) -> OrderRequest:
    return OrderRequest(
        event.event_id,
        event.order_id,
        event.correlation_id,
        event.payload.amount_minor,
        event.payload.currency,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("outcomes", "fails"),
    [
        ([True, True], False),
        ([True, True], True),
        ([False], False),
        ([True, False], False),
    ],
)
async def test_payment_runs_sql_writes_in_one_transaction(
    order_event: OrderCreated, outcomes: list[bool], fails: bool
) -> None:
    sessions = MagicMock()
    session = MagicMock(spec=AsyncSession)
    transaction = sessions.begin.return_value
    transaction.__aenter__.return_value = session
    result = MagicMock(spec=Result)
    result.scalar_one_or_none.side_effect = [
        uuid4() if inserted else None for inserted in outcomes
    ]
    session.execute.return_value = result
    event = order_event.model_copy(update={"order_id": UUID(int=1 if fails else 2)})
    await PaymentService(
        postgres_transactions(sessions, consumer.PAYMENT_GROUP)
    ).process(order_request(event))
    transaction.__aexit__.assert_awaited_once_with(None, None, None)
    writes = [call.args[0] for call in session.execute.await_args_list]
    assert writes[0].table.name == "processed_events"
    assert "ON CONFLICT (consumer_name, event_id) DO NOTHING" in str(writes[0])
    assert writes[0].compile().params["consumer_name"] == consumer.PAYMENT_GROUP
    assert writes[0].compile().params["event_id"] == event.event_id
    if len(outcomes) == 1:
        assert len(writes) == 1
        return
    assert writes[1].table.name == "payments"
    assert "ON CONFLICT (order_id) DO NOTHING" in str(writes[1])
    if not outcomes[1]:
        assert len(writes) == 2
        return
    assert len(writes) == 3 and writes[2].table.name == "outbox"
    payment = writes[1].compile().params
    result_values = writes[2].compile().params
    event_result = decode_event(result_values["payload"])
    assert isinstance(event_result, (PaymentCompleted, PaymentFailed))
    assert result_values["topic"] == PAYMENTS_TOPIC
    assert event_result.order_id == payment["order_id"] == event.order_id
    assert (
        event_result.correlation_id == payment["correlation_id"] == event.correlation_id
    )
    assert event_result.event_id == result_values["event_id"] != event.event_id
    assert event_result.payload.payment_id == payment["id"]
    assert payment["currency"] == "RUB" and payment["amount_minor"] == 1000
    if fails:
        assert isinstance(event_result, PaymentFailed)
        assert (
            event_result.payload.reason_code
            == payment["reason_code"]
            == "simulated_decline"
        )
        assert payment["status"] == "failed"
    else:
        assert isinstance(event_result, PaymentCompleted)
        assert payment["status"] == "completed" and payment["reason_code"] is None


@pytest.fixture
def client(order_event: OrderCreated) -> MagicMock:
    broker = MagicMock()
    broker.getone = AsyncMock(
        return_value=SimpleNamespace(
            topic=ORDERS_TOPIC,
            partition=2,
            offset=8,
            key=event_key(order_event),
            value=encode_event(order_event),
        )
    )
    broker.commit = AsyncMock()
    broker.start = AsyncMock()
    broker.stop = AsyncMock()
    return broker


@pytest.mark.asyncio
async def test_consumer_confirms_only_after_process_returns(
    client: MagicMock, order_event: OrderCreated
) -> None:
    async def process(request: OrderRequest) -> None:
        client.commit.assert_not_awaited()
        assert request == order_request(order_event)

    adapter = PaymentConsumer(client, process, ConsumerReadiness())
    adapter.assignment.on_partitions_assigned({PARTITION})
    await adapter.consume_one()
    client.subscribe.assert_called_once_with(
        [ORDERS_TOPIC], listener=adapter.assignment
    )
    client.commit.assert_awaited_once_with({PARTITION: 9})


@pytest.mark.asyncio
async def test_consumer_drains_in_flight_record_and_commits_before_stop(
    client: MagicMock,
) -> None:
    stopping, in_flight, release = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def process(_: OrderRequest) -> None:
        in_flight.set()
        await release.wait()

    adapter = PaymentConsumer(client, process, ConsumerReadiness())
    adapter.assignment.on_partitions_assigned({PARTITION})

    def assert_committed() -> None:
        client.commit.assert_awaited_once_with({PARTITION: 9})

    client.stop.side_effect = assert_committed
    async with asyncio.timeout(2), asyncio.TaskGroup() as group:
        group.create_task(kafka.run_consumer(lambda: adapter, stopping))
        await in_flight.wait()
        stopping.set()
        client.commit.assert_not_awaited()
        client.stop.assert_not_awaited()
        release.set()
    client.getone.assert_awaited_once()
    client.stop.assert_awaited_once()


@pytest.mark.asyncio
async def test_consumer_stops_after_start_failure_during_shutdown(
    client: MagicMock,
) -> None:
    stopping = asyncio.Event()

    def fail() -> None:
        stopping.set()
        raise KafkaConnectionError("broker unavailable")

    client.start.side_effect = fail
    adapter = PaymentConsumer(client, AsyncMock(), ConsumerReadiness())
    factory = MagicMock(return_value=adapter)
    await kafka.run_consumer(factory, stopping)
    await kafka.run_consumer(factory, stopping)
    factory.assert_called_once_with()
    client.stop.assert_awaited_once()
    client.getone.assert_not_awaited()
    client.commit.assert_not_awaited()


@pytest.mark.asyncio
async def test_consumer_poll_never_processes_a_record_after_shutdown(
    client: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(kafka, "FETCH_POLL_SECONDS", 0.01)
    stopping = asyncio.Event()
    process = AsyncMock()
    adapter = PaymentConsumer(client, process, ConsumerReadiness())

    client.getone.side_effect = asyncio.Event().wait
    await adapter.consume_one(stopping)

    client.getone.side_effect = TimeoutError("driver error")
    with pytest.raises(TimeoutError, match="driver error"):
        await adapter.consume_one(stopping)

    def fetch_during_shutdown() -> object:
        stopping.set()
        return client.getone.return_value

    client.getone.side_effect = fetch_during_shutdown
    await adapter.consume_one(stopping)
    process.assert_not_awaited()
    client.commit.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("problem", ["topic", "missing", "malformed", "type", "key"])
async def test_invalid_records_are_paused_and_logged(
    client: MagicMock,
    order_event: OrderCreated,
    problem: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    record = client.getone.return_value
    if problem == "topic":
        record.topic = "unexpected"
    elif problem == "missing":
        record.value = None
    elif problem == "malformed":
        record.value = b'{"schema_version":true}'
    elif problem == "type":
        record.value = encode_event(
            PaymentCompleted(
                event_id=order_event.event_id,
                order_id=order_event.order_id,
                correlation_id=order_event.correlation_id,
                schema_version=1,
                occurred_at=order_event.occurred_at,
                event_type="payment.completed",
                payload=PaymentCompletedPayload(payment_id=uuid4()),
            )
        )
    else:
        record.key = b"wrong-key"
    partition = TopicPartition(record.topic, record.partition)
    process = AsyncMock()
    readiness = ConsumerReadiness()
    adapter = PaymentConsumer(client, process, readiness)
    adapter.assignment.on_partitions_assigned({partition})
    await adapter.consume_one()
    client.pause.assert_called_once_with(partition)
    client.commit.assert_not_awaited()
    process.assert_not_awaited()
    assert not readiness.ready
    (entry,) = caplog.records
    assert entry.__dict__["offset"] == record.offset
    if problem in {"type", "key"}:
        assert entry.__dict__["event_id"] == str(order_event.event_id)


@pytest.mark.asyncio
async def test_no_processing_before_assignment(client: MagicMock) -> None:
    process = AsyncMock()
    adapter = PaymentConsumer(client, process, ConsumerReadiness())
    with pytest.raises(OwnershipLost):
        await adapter.consume_one()
    process.assert_not_awaited()
    client.commit.assert_not_awaited()


@pytest.mark.asyncio
async def test_prior_assignment_cannot_commit_after_database_returns(
    client: MagicMock,
) -> None:
    async def process(_: OrderRequest) -> None:
        adapter.assignment.on_partitions_revoked({PARTITION})
        adapter.assignment.on_partitions_assigned({PARTITION})

    adapter = PaymentConsumer(client, process, ConsumerReadiness())
    adapter.assignment.on_partitions_assigned({PARTITION})
    with pytest.raises(OwnershipLost):
        await adapter.consume_one()
    client.commit.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("external_cancel", [False, True])
async def test_revoke_or_cancel_during_pending_commit(
    client: MagicMock, external_cancel: bool
) -> None:
    commit_started, commit_stopped = asyncio.Event(), asyncio.Event()

    async def commit(_: dict[TopicPartition, int]) -> None:
        commit_started.set()
        try:
            await asyncio.Event().wait()
        finally:
            commit_stopped.set()

    client.commit.side_effect = commit
    adapter = PaymentConsumer(client, AsyncMock(), ConsumerReadiness())
    adapter.assignment.on_partitions_assigned({PARTITION})

    async def consume() -> None:
        if external_cancel:
            await adapter.consume_one()
        else:
            with pytest.raises(OwnershipLost):
                await adapter.consume_one()

    async with asyncio.timeout(5), asyncio.TaskGroup() as tasks:
        task = tasks.create_task(consume())
        await commit_started.wait()
        if external_cancel:
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        else:
            adapter.assignment.on_partitions_revoked({PARTITION})
            adapter.assignment.on_partitions_assigned({PARTITION})
            await task
    assert commit_stopped.is_set()
    assert adapter.assignment.pending_commit is None


@pytest.mark.asyncio
@pytest.mark.parametrize("fail_at_commit", [False, True])
async def test_rejoin_discards_unconfirmed_local_position(
    client: MagicMock, monkeypatch: pytest.MonkeyPatch, fail_at_commit: bool
) -> None:
    reconnect = MagicMock()
    reconnect.start = AsyncMock()
    reconnect.stop = AsyncMock(side_effect=KafkaConnectionError)
    reconnect.getone = AsyncMock(side_effect=asyncio.CancelledError)
    factory = MagicMock(side_effect=[client, reconnect])

    async def assign() -> None:
        listener = client.subscribe.call_args.kwargs["listener"]
        listener.on_partitions_assigned({PARTITION})

    client.start.side_effect = assign
    monkeypatch.setattr(consumer, "create_consumer", factory)
    backoff = AsyncMock()
    monkeypatch.setattr(asyncio, "sleep", backoff)
    readiness = ConsumerReadiness()
    process = AsyncMock()
    if fail_at_commit:
        client.commit.side_effect = KafkaConnectionError
    else:
        process.side_effect = OperationalError(None, None, AdminShutdown())
    with pytest.raises(asyncio.CancelledError):
        await consumer.run_consumer("broker:9092", process, readiness)
    client.getone.assert_awaited_once()
    client.stop.assert_awaited_once()
    reconnect.stop.assert_awaited_once()
    process.assert_awaited_once()
    assert client.commit.await_count == int(fail_at_commit)
    backoff.assert_awaited_once_with(0.25 if fail_at_commit else 0.5)
    assert not readiness.ready


@pytest.mark.asyncio
@pytest.mark.parametrize("permanent_error", [True, False])
async def test_consumer_replays_only_after_an_availability_error(
    client: MagicMock, monkeypatch: pytest.MonkeyPatch, permanent_error: bool
) -> None:
    readiness = ConsumerReadiness()
    stopping = asyncio.Event()
    loss = OperationalError(None, None, AdminShutdown())
    integrity = IntegrityError(None, None, UniqueViolation())
    process = AsyncMock(side_effect=[None, integrity if permanent_error else loss])
    factory = MagicMock(return_value=client)
    monkeypatch.setattr(consumer, "create_consumer", factory)

    async def assign() -> None:
        listener = client.subscribe.call_args.kwargs["listener"]
        listener.on_partitions_assigned({PARTITION})

    async def wait(*_: object) -> None:
        stopping.set()

    client.start.side_effect = assign
    valid = client.getone.return_value
    invalid = SimpleNamespace(**(vars(valid) | {"value": None}))
    client.getone.side_effect = [invalid, valid, valid]
    retry_wait = AsyncMock(side_effect=wait)
    monkeypatch.setattr("service_runtime.database.wait_or_stop", retry_wait)
    if permanent_error:
        with pytest.raises(IntegrityError):
            await consumer.run_consumer("broker:9092", process, readiness, stopping)
        retry_wait.assert_not_awaited()
    else:
        await consumer.run_consumer("broker:9092", process, readiness, stopping)
        retry_wait.assert_awaited_once_with(0.5, stopping)
    assert process.await_count == 2
    client.commit.assert_awaited_once()
    client.stop.assert_awaited_once()
    factory.assert_called_once()
    assert not readiness.ready


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure", [KafkaConnectionError, TimeoutError, asyncio.CancelledError]
)
async def test_stop_failure_cannot_create_replacement_consumer(
    client: MagicMock, monkeypatch: pytest.MonkeyPatch, failure: type[BaseException]
) -> None:
    client.getone.side_effect = KafkaConnectionError
    client.stop.side_effect = failure
    factory = MagicMock(return_value=client)
    monkeypatch.setattr(consumer, "create_consumer", factory)
    readiness = ConsumerReadiness(ready=True)

    with pytest.raises(ConsumerShutdownError) as error:
        await consumer.run_consumer("broker:9092", AsyncMock(), readiness)

    assert isinstance(error.value.__cause__, failure)
    factory.assert_called_once_with("broker:9092")
    client.stop.assert_awaited_once()
    client.commit.assert_not_awaited()
    assert not readiness.ready


@pytest.mark.asyncio
@pytest.mark.parametrize("resists_cancel", [False, True])
async def test_stop_deadline_fails_closed_even_if_driver_stays_active(
    client: MagicMock, monkeypatch: pytest.MonkeyPatch, resists_cancel: bool
) -> None:
    cancelled, release = asyncio.Event(), asyncio.Event()
    stop_tasks: list[asyncio.Task[object]] = []

    async def stop() -> None:
        task = asyncio.current_task()
        assert task is not None
        stop_tasks.append(task)
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.set()
            if resists_cancel:
                await release.wait()
                raise KafkaConnectionError("late shutdown error")
            raise

    client.getone.side_effect = KafkaConnectionError
    client.stop.side_effect = stop
    factory = MagicMock(return_value=client)
    monkeypatch.setattr(consumer, "create_consumer", factory)
    monkeypatch.setattr(kafka, "CONSUMER_STOP_TIMEOUT", 0.1)
    readiness = ConsumerReadiness(ready=True)
    try:
        async with asyncio.timeout(2):
            with pytest.raises(ConsumerShutdownError, match="timed out"):
                await consumer.run_consumer("broker:9092", AsyncMock(), readiness)
            await cancelled.wait()
            assert stop_tasks[0].done() is not resists_cancel
            factory.assert_called_once_with("broker:9092")
            client.stop.assert_awaited_once()
            client.commit.assert_not_awaited()
            assert not readiness.ready
    finally:
        release.set()
        await asyncio.gather(*stop_tasks, return_exceptions=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("stop_failed", [False, True])
async def test_external_cancel_during_stop_is_deferred_and_propagated(
    client: MagicMock, monkeypatch: pytest.MonkeyPatch, stop_failed: bool
) -> None:
    entered, release, finished = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def stop() -> None:
        listener = client.subscribe.call_args.kwargs["listener"]
        listener.on_partitions_assigned({PARTITION})
        entered.set()
        await release.wait()
        finished.set()
        if stop_failed:
            raise KafkaConnectionError("stop failed during cancellation")

    client.getone.side_effect = KafkaConnectionError
    client.stop.side_effect = stop
    factory = MagicMock(return_value=client)
    monkeypatch.setattr(consumer, "create_consumer", factory)
    readiness = ConsumerReadiness(ready=True)

    async with asyncio.timeout(2), asyncio.TaskGroup() as tasks:
        task = tasks.create_task(
            consumer.run_consumer("broker:9092", AsyncMock(), readiness)
        )
        await entered.wait()
        assert not readiness.ready
        task.cancel("external cancellation")
        # Даем владельцу задачи обработать отмену, пока stop заблокирован.
        await asyncio.sleep(0)
        assert not task.done()
        release.set()
        with pytest.raises(asyncio.CancelledError, match="external cancellation"):
            await task
    assert finished.is_set()
    client.stop.assert_awaited_once()
    factory.assert_called_once_with("broker:9092")
    client.commit.assert_not_awaited()
    assert not readiness.ready


def test_consumer_uses_agreed_group_and_manual_commit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    constructor = MagicMock()
    monkeypatch.setattr(kafka, "AIOKafkaConsumer", constructor)
    assert consumer.create_consumer("broker:9092") is constructor.return_value
    constructor.assert_called_once_with(
        bootstrap_servers="broker:9092",
        group_id="payment-service.v1",
        client_id="payment-service.v1",
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        request_timeout_ms=5000,
    )


def test_payment_app_readiness_and_shutdown(monkeypatch: pytest.MonkeyPatch) -> None:
    engine = MagicMock(spec=AsyncEngine)
    connection = MagicMock(spec=AsyncConnection)
    engine.connect.return_value.__aenter__.return_value = connection
    sessions = MagicMock()
    consumer_started, workers_stopped = Event(), set[str]()
    states: list[ConsumerReadiness] = []

    async def consume(
        _: str, __: object, readiness: ConsumerReadiness, stopping: asyncio.Event
    ) -> None:
        states.append(readiness)
        consumer_started.set()
        await stopping.wait()
        workers_stopped.add("consumer")

    async def publish(_: object, __: object, ___: str, stopping: asyncio.Event) -> None:
        await stopping.wait()
        workers_stopped.add("publisher")

    def dispose() -> None:
        assert workers_stopped == {"consumer", "publisher"}

    engine.dispose.side_effect = dispose
    monkeypatch.setattr(service, "create_database", lambda _: (engine, sessions))
    monkeypatch.setattr(service, "run_consumer", consume)
    monkeypatch.setattr(service, "run_publisher", publish)
    with TestClient(
        service.create_app(URL.create("postgresql+psycopg"), "broker:9092")
    ) as http:
        assert consumer_started.wait(timeout=5)
        assert http.get("/ready").status_code == 503
        states[0].ready = True
        assert http.get("/ready").json() == {"status": "ready"}
        connection.execute.side_effect = lambda _: setattr(states[0], "ready", False)
        assert http.get("/ready").status_code == 503
        states[0].ready = True
        connection.execute.side_effect = OperationalError(None, None, AdminShutdown())
        assert http.get("/ready").status_code == 503
    engine.dispose.assert_awaited_once()


@pytest.mark.asyncio
async def test_payment_lifespan_receives_consumer_shutdown_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    engine = MagicMock(spec=AsyncEngine)
    engine.connect.return_value.__aenter__.return_value = MagicMock(
        spec=AsyncConnection
    )
    publisher_started, publisher_stopped = asyncio.Event(), asyncio.Event()
    failure = ConsumerShutdownError("Kafka consumer stop timed out")

    async def consume(*_: object) -> None:
        await publisher_started.wait()
        raise failure

    async def publish(*_: object) -> None:
        publisher_started.set()
        try:
            await asyncio.Event().wait()
        finally:
            publisher_stopped.set()

    monkeypatch.setattr(service, "create_database", lambda _: (engine, MagicMock()))
    monkeypatch.setattr(service, "run_consumer", consume)
    monkeypatch.setattr(service, "run_publisher", publish)
    app = service.create_app(URL.create("postgresql+psycopg"), "broker:9092")
    async with asyncio.timeout(2):
        with pytest.raises(ExceptionGroup) as error:
            async with app.router.lifespan_context(app):
                await asyncio.Event().wait()
    assert error.value.exceptions == (failure,)
    assert publisher_stopped.is_set()
    engine.dispose.assert_awaited_once()


def test_payment_console(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(
        "PAYMENTS_DATABASE_URL", "postgresql+psycopg://localhost/payments"
    )
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "broker:9092")
    monkeypatch.setenv("SERVICE_HOST", "0.0.0.0")
    app_factory = MagicMock()
    serve = MagicMock()
    monkeypatch.setattr(service, "create_app", app_factory)
    monkeypatch.setattr(service, "serve", serve)
    service.main()
    assert app_factory.call_args.args[0].database == "payments"
    assert app_factory.call_args.args[1] == "broker:9092"
    serve.assert_called_once_with(
        app_factory.return_value, "payment-service", "0.0.0.0", 8001
    )
