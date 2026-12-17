"""Модульные проверки решений о публикации, адаптеров и жизненного цикла задач."""

import asyncio
import logging
from collections.abc import Awaitable, Callable
from functools import partial
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest
from aiokafka.errors import (
    KafkaConnectionError,
    KafkaTimeoutError,
    MessageSizeTooLargeError,
)
from psycopg.errors import AdminShutdown, UndefinedTable
from sqlalchemy import Result
from sqlalchemy.dialects import postgresql
from sqlalchemy.exc import OperationalError, ProgrammingError

from event_contracts.codec import encode_event
from event_contracts.schemas import OrderCreated, OrderCreatedPayload
from order_service.persistence import outbox
from outbox_publisher import kafka, runtime
from outbox_publisher.application import (
    MessageSender,
    OutboxDatabaseUnavailable,
    OutboxMessage,
    OutboxPublisher,
    OutboxStore,
    PublishAck,
    PublishPolicy,
    PublishUnavailable,
)
from outbox_publisher.postgres import PostgresOutbox
from payment_service import main as payment_main
from payment_service.persistence import outbox as payment_outbox


@pytest.fixture
def message() -> OutboxMessage:
    event = OrderCreated.model_validate_json(
        '{"event_id":"4edcf930-8083-4276-90f2-4ac32fa34b5b",'
        '"order_id":"128df326-2a7f-4bb7-ac24-9f4f9b911e75",'
        '"correlation_id":"d0bff12c-0230-4b79-bc01-7ccc4b26ba42",'
        '"occurred_at":"2026-12-09T01:02:03Z",'
        '"event_type":"order.created","schema_version":1,'
        '"payload":{"amount_minor":1000,"currency":"RUB"}}'
    )
    assert event.payload == OrderCreatedPayload(amount_minor=1000, currency="RUB")
    return OutboxMessage(
        event.event_id,
        event.order_id,
        event.correlation_id,
        uuid4(),
        "orders.events.v1",
        encode_event(event),
        3,
    )


@pytest.mark.parametrize(
    "values",
    [
        {"lease_seconds": float("inf")},
        {"publish_timeout": 0.0},
        {"publish_timeout": 30.0},
        {"cleanup_timeout": 0.0},
        {"cleanup_timeout": float("nan")},
        {"cleanup_timeout": float("inf")},
        {"lease_seconds": 7.0},
        {"idle_seconds": float("nan")},
        {"retry_min": 0},
        {"retry_min": 3, "retry_max": 2},
    ],
)
def test_invalid_policy(values: dict[str, int | float]) -> None:
    with pytest.raises(ValueError):
        PublishPolicy(**values)  # type: ignore[arg-type]


def test_retry_delay_saturates() -> None:
    policy = PublishPolicy(retry_min=2, retry_max=9)
    assert [policy.retry_delay(i) for i in [0, 1, 2, 3, 2**31 - 1]] == [2, 4, 8, 9, 9]


@pytest.mark.asyncio
@pytest.mark.parametrize("owned", [True, False])
@pytest.mark.parametrize("failure", [False, True])
async def test_publish_records_only_the_observed_outcome(
    message: OutboxMessage, caplog: pytest.LogCaptureFixture, owned: bool, failure: bool
) -> None:
    store = MagicMock(spec=OutboxStore)
    sender = MagicMock(spec=MessageSender)
    sender.send.return_value = PublishAck(2, 17)
    store.claim.return_value = message
    store.mark_published.return_value = owned
    store.reschedule.return_value = owned
    if failure:
        sender.send.side_effect = PublishUnavailable("broker unavailable")
    with caplog.at_level(logging.DEBUG, logger="outbox_publisher.application"):
        assert await OutboxPublisher(store, sender, PublishPolicy()).publish_once()
    store.claim.assert_awaited_once_with(30.0)
    sender.send.assert_awaited_once_with(
        message.topic, str(message.order_id).encode("ascii"), message.payload
    )
    if failure:
        store.mark_published.assert_not_awaited()
        store.reschedule.assert_awaited_once_with(message, 8)
    else:
        store.mark_published.assert_awaited_once_with(message)
        store.reschedule.assert_not_awaited()
    assert caplog.messages[:2] == ["Outbox event claimed", "Kafka send started"]
    expected = "Outbox retry requested" if failure else "Kafka ACK received"
    diagnostic = next(entry for entry in caplog.records if entry.message == expected)
    if failure:
        assert vars(diagnostic)["attempt"] == 5
        assert "Kafka ACK received" not in caplog.messages
    else:
        assert (vars(diagnostic)["partition"], vars(diagnostic)["offset"]) == (2, 17)
        assert vars(diagnostic)["attempt"] == 4
        assert vars(diagnostic)["duration_ms"] >= 0
    record = caplog.records[-1]
    assert record.__dict__["event_id"] == str(message.event_id)
    assert record.__dict__["order_id"] == str(message.order_id)
    assert record.__dict__["correlation_id"] == str(message.correlation_id)
    if not owned:
        assert record.message == "Outbox lease no longer owned"


@pytest.mark.asyncio
async def test_worker_idles_until_cancelled(
    message: OutboxMessage, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = MagicMock(spec=OutboxStore)
    sender = MagicMock(spec=MessageSender)
    idle = AsyncMock(side_effect=asyncio.CancelledError)
    store.claim.side_effect = [message, None]
    monkeypatch.setattr("outbox_publisher.application.asyncio.sleep", idle)
    with pytest.raises(asyncio.CancelledError):
        await OutboxPublisher(store, sender, PublishPolicy()).run()
    sender.send.assert_awaited_once()
    idle.assert_awaited_once_with(0.25)


@pytest.mark.asyncio
async def test_worker_finalizes_in_flight_publication_on_shutdown(
    message: OutboxMessage,
) -> None:
    store = MagicMock(spec=OutboxStore)
    store.claim.return_value = message
    store.mark_published.return_value = True
    sender = MagicMock(spec=MessageSender)
    stopping = asyncio.Event()

    def complete(*_: object) -> PublishAck:
        stopping.set()
        return PublishAck(0, 0)

    sender.send.side_effect = complete
    await OutboxPublisher(store, sender, PublishPolicy()).run(stopping)
    store.mark_published.assert_awaited_once_with(message)
    store.claim.assert_awaited_once()


@pytest.mark.asyncio
async def test_postgres_store_uses_a_new_transaction_for_each_operation(
    message: OutboxMessage,
) -> None:
    sessions = MagicMock()
    session = sessions.begin.return_value.__aenter__.return_value
    result = MagicMock(spec=Result)
    execute = session.execute = AsyncMock(return_value=result)
    result.mappings.return_value.one_or_none.side_effect = [
        {
            "event_id": message.event_id,
            "order_id": message.order_id,
            "lease_token": message.lease_token,
            "topic": message.topic,
            "payload": message.payload,
            "attempts": message.attempts,
        },
        None,
    ]
    result.scalar_one_or_none.side_effect = [message.event_id, None]
    store = PostgresOutbox(sessions, outbox)
    assert await store.claim(30) == message
    assert await store.claim(30) is None
    assert await store.mark_published(message)
    assert not await store.reschedule(message, 8)
    assert sessions.begin.call_count == 4
    assert sessions.begin.return_value.__aexit__.await_count == 4
    statements = [
        call.args[0].compile(dialect=postgresql.dialect())  # type: ignore[no-untyped-call]
        for call in execute.await_args_list
    ]
    assert "FOR UPDATE SKIP LOCKED" in str(statements[0])
    assert "ORDER BY outbox.next_attempt_at, outbox.event_id" in str(statements[0])
    assert all(
        message.lease_token in statement.params.values() for statement in statements[2:]
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("operation", ["claim", "reschedule", "mark_published"])
@pytest.mark.parametrize("transient", [True, False])
async def test_outbox_commit_failures_keep_their_recovery_semantics(
    message: OutboxMessage, operation: str, transient: bool
) -> None:
    sessions = MagicMock()
    transaction = sessions.begin.return_value
    result = MagicMock(spec=Result)
    result.mappings.return_value.one_or_none.return_value = None
    transaction.__aenter__.return_value.execute = AsyncMock(return_value=result)
    failure = (
        OperationalError(None, None, AdminShutdown())
        if transient
        else ProgrammingError(None, None, UndefinedTable())
    )
    transaction.__aexit__.side_effect = failure
    store = PostgresOutbox(sessions, outbox)
    callbacks: dict[str, Callable[[], Awaitable[OutboxMessage | bool | None]]] = {
        "claim": partial(store.claim, 30),
        "reschedule": partial(store.reschedule, message, 8),
        "mark_published": partial(store.mark_published, message),
    }
    with pytest.raises(OutboxDatabaseUnavailable if transient else ProgrammingError):
        await callbacks[operation]()
    sessions.begin.assert_called_once()


@pytest.mark.asyncio
async def test_outbox_recovers_by_claiming_again_after_ambiguous_finish(
    message: OutboxMessage,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store = MagicMock(spec=OutboxStore)
    sender = MagicMock(spec=MessageSender)
    sender.send.return_value = PublishAck(0, 0)
    store.claim.side_effect = [message, None]
    store.mark_published.side_effect = OutboxDatabaseUnavailable
    stopping = asyncio.Event()
    backoff = AsyncMock()
    monkeypatch.setattr("service_runtime.database.wait_or_stop", backoff)

    async def idle(_: float) -> None:
        stopping.set()

    monkeypatch.setattr("outbox_publisher.application.asyncio.sleep", idle)
    await OutboxPublisher(store, sender, PublishPolicy()).run(stopping)
    backoff.assert_awaited_once_with(0.5, stopping)
    assert store.claim.await_count == 2
    sender.send.assert_awaited_once()
    store.mark_published.assert_awaited_once_with(message)


@pytest.fixture
def producer(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    transport = MagicMock()
    transport.start = AsyncMock()
    transport.send_and_wait = AsyncMock()
    transport.stop = AsyncMock()
    transport._sender.close = AsyncMock()
    transport.client.close = AsyncMock()
    constructor = MagicMock(return_value=transport)
    monkeypatch.setattr(kafka, "AIOKafkaProducer", constructor)
    return constructor


@pytest.mark.asyncio
async def test_kafka_ack_and_idempotent_options(producer: MagicMock) -> None:
    transport = producer.return_value
    sender = kafka.KafkaSender("broker:9092")
    await sender.send("topic", b"key", b"payload")
    await sender.send("topic", b"key", b"payload")
    await sender.close()
    await sender.close()
    producer.assert_called_once_with(
        bootstrap_servers="broker:9092",
        acks="all",
        enable_idempotence=True,
        request_timeout_ms=3000,
    )
    transport.start.assert_awaited_once()
    assert transport.send_and_wait.await_count == 2
    transport.send_and_wait.assert_awaited_with("topic", b"payload", key=b"key")
    transport.stop.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("phase", "error", "expected"),
    [
        ("start", KafkaConnectionError, PublishUnavailable),
        ("send_and_wait", KafkaTimeoutError, PublishUnavailable),
        ("send_and_wait", asyncio.CancelledError, asyncio.CancelledError),
        ("send_and_wait", MessageSizeTooLargeError, MessageSizeTooLargeError),
    ],
)
async def test_kafka_error_handling(
    producer: MagicMock,
    phase: str,
    error: type[BaseException],
    expected: type[BaseException],
) -> None:
    transport = producer.return_value
    getattr(transport, phase).side_effect = error
    sender = kafka.KafkaSender("broker:9092")
    with pytest.raises(expected):
        await sender.send("topic", b"key", b"payload")
    if expected is MessageSizeTooLargeError:
        transport.stop.assert_not_awaited()
    else:
        transport.stop.assert_awaited_once()
    transport._sender.close.assert_not_awaited()
    transport._message_accumulator.fail_all.assert_not_called()
    transport.client.close.assert_not_awaited()
    await sender.close()
    transport.stop.assert_awaited_once()


@pytest.mark.asyncio
async def test_kafka_constructor_unavailability(producer: MagicMock) -> None:
    producer.side_effect = KafkaConnectionError
    with pytest.raises(PublishUnavailable):
        await kafka.KafkaSender("broker:9092").send("topic", b"key", b"payload")


@pytest.mark.parametrize("cleanup_timeout", [0.0, float("inf"), float("nan")])
def test_kafka_rejects_unbounded_cleanup(cleanup_timeout: float) -> None:
    with pytest.raises(ValueError):
        kafka.KafkaSender("broker:9092", cleanup_timeout=cleanup_timeout)


@pytest.mark.asyncio
@pytest.mark.parametrize("broker_available", [True, False])
async def test_hanging_kafka_cleanup_keeps_retry_and_leaves_no_tasks(
    producer: MagicMock, message: OutboxMessage, broker_available: bool
) -> None:
    transport = producer.return_value
    flush_ready = asyncio.Event()
    flushed: list[asyncio.Task[bool]] = []
    finished: list[str] = []

    async def hang(phase: str) -> None:
        try:
            await asyncio.Event().wait()
        finally:
            finished.append(phase)

    async def stop() -> None:
        # В aiokafka метод stop запускает отправку накопленных данных и ждет ее без управления отменой.
        flushed.append(asyncio.create_task(flush_ready.wait()))
        try:
            await asyncio.wait(flushed)
        finally:
            finished.append("producer")

    async def stalled_send(*_: object, **__: object) -> None:
        await hang("send")

    transport.stop.side_effect = stop
    transport._sender.close.side_effect = partial(hang, "sender")
    transport.client.close.side_effect = partial(hang, "client")
    transport._message_accumulator.fail_all.side_effect = lambda _: flush_ready.set()
    if broker_available:
        transport.send_and_wait.side_effect = stalled_send
    else:
        transport.start.side_effect = KafkaConnectionError
    store = MagicMock(spec=OutboxStore)
    store.claim.return_value = message
    policy = PublishPolicy(publish_timeout=0.05, cleanup_timeout=0.2)
    sender = kafka.KafkaSender("broker:9092", cleanup_timeout=policy.cleanup_timeout)
    baseline = asyncio.all_tasks()
    async with asyncio.timeout(1):
        assert await OutboxPublisher(store, sender, policy).publish_once()
        await sender.close()
    assert finished[-3:] == ["producer", "sender", "client"]
    assert len(flushed) == 1 and flushed[0].done()
    assert asyncio.all_tasks() == baseline
    transport.stop.assert_awaited_once()
    transport._sender.close.assert_awaited_once()
    transport.client.close.assert_awaited_once()
    store.mark_published.assert_not_awaited()
    store.reschedule.assert_awaited_once_with(message, 8)


@pytest.mark.asyncio
async def test_external_cancellation_during_hanging_cleanup_is_propagated(
    producer: MagicMock, message: OutboxMessage
) -> None:
    transport = producer.return_value
    producer_entered, sender_entered = asyncio.Event(), asyncio.Event()
    finished: list[str] = []

    async def stop() -> None:
        producer_entered.set()
        try:
            await asyncio.Event().wait()
        finally:
            finished.append("producer")

    async def stop_sender() -> None:
        sender_entered.set()
        try:
            await asyncio.Event().wait()
        finally:
            finished.append("sender")

    transport.stop.side_effect = stop
    transport._sender.close.side_effect = stop_sender
    transport.send_and_wait.side_effect = KafkaConnectionError
    store = MagicMock(spec=OutboxStore)
    store.claim.return_value = message
    policy = PublishPolicy(cleanup_timeout=0.3)
    sender = kafka.KafkaSender("broker:9092", cleanup_timeout=policy.cleanup_timeout)
    baseline = asyncio.all_tasks()
    async with asyncio.timeout(1), asyncio.TaskGroup() as tasks:
        publish = tasks.create_task(
            OutboxPublisher(store, sender, policy).publish_once()
        )
        await producer_entered.wait()
        publish.cancel()
        await sender_entered.wait()
        assert not publish.done()
        publish.cancel()
        with pytest.raises(asyncio.CancelledError):
            await publish
    assert finished == ["producer", "sender"]
    assert asyncio.all_tasks() == baseline
    transport.client.close.assert_awaited_once()
    store.mark_published.assert_not_awaited()
    store.reschedule.assert_not_awaited()


@pytest.mark.asyncio
async def test_cleanup_error_does_not_replace_send_cancellation(
    producer: MagicMock, caplog: pytest.LogCaptureFixture
) -> None:
    transport = producer.return_value
    transport.send_and_wait.side_effect = asyncio.CancelledError
    transport.stop.side_effect = RuntimeError("cleanup failed")
    with pytest.raises(asyncio.CancelledError):
        await kafka.KafkaSender("broker:9092").send("topic", b"key", b"payload")
    transport.client.close.assert_awaited_once()
    assert "Kafka producer cleanup failed during cancellation" in caplog.messages


@pytest.mark.asyncio
async def test_runtime_closes_kafka_on_worker_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    publisher = MagicMock()
    publisher.run = AsyncMock(side_effect=RuntimeError("worker failed"))
    transport = MagicMock()
    transport.close = AsyncMock()
    sender_constructor = MagicMock(return_value=transport)
    monkeypatch.setattr(runtime, "KafkaSender", sender_constructor)
    monkeypatch.setattr(runtime, "OutboxPublisher", MagicMock(return_value=publisher))
    with pytest.raises(RuntimeError, match="worker failed"):
        await runtime.run_publisher(MagicMock(), outbox, "broker:9092")
    sender_constructor.assert_called_once_with(
        "broker:9092", cleanup_timeout=PublishPolicy().cleanup_timeout
    )
    transport.close.assert_awaited_once()


def test_payment_console_closes_database(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(
        "PAYMENTS_DATABASE_URL", "postgresql+psycopg://localhost/payments"
    )
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "broker:9092")
    engine, sessions = MagicMock(), MagicMock()
    engine.dispose = AsyncMock()
    database = MagicMock(return_value=(engine, sessions))
    check = AsyncMock()
    worker = AsyncMock(side_effect=RuntimeError("worker failed"))
    configure_logging = MagicMock()
    monkeypatch.setattr(payment_main, "create_database", database)
    monkeypatch.setattr(payment_main, "check_database", check)
    monkeypatch.setattr(payment_main, "run_publisher", worker)
    monkeypatch.setattr(payment_main, "configure_logging", configure_logging)
    with pytest.raises(RuntimeError, match="worker failed"):
        payment_main.main()
    assert database.call_args.args[0].database == "payments"
    check.assert_awaited_once_with(engine)
    configure_logging.assert_called_once_with("payment-service")
    worker.assert_awaited_once_with(sessions, payment_outbox, "broker:9092")
    engine.dispose.assert_awaited_once()
