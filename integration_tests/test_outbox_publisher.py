"""Проверки доставки из outbox и восстановления с PostgreSQL и Kafka."""

import asyncio
import socket
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest
from aiokafka import AIOKafkaConsumer, ConsumerRecord
from conftest import migrated_database, run_compose
from sqlalchemy import URL, RowMapping, Table, func, select
from sqlalchemy.ext.asyncio import AsyncEngine
from testcontainers.compose import DockerCompose

from event_contracts.codec import decode_event, encode_event, event_key, event_topic
from event_contracts.schemas import (
    Event,
    OrderCreated,
    OrderCreatedPayload,
    PaymentCompleted,
    PaymentCompletedPayload,
)
from order_service import persistence as orders
from outbox_publisher.application import (
    MessageSender,
    OutboxPublisher,
    PublishAck,
    PublishPolicy,
)
from outbox_publisher.kafka import KafkaSender
from outbox_publisher.postgres import PostgresOutbox
from outbox_publisher.runtime import run_publisher
from payment_service import persistence as payments


@dataclass(frozen=True)
class Case:
    url: URL
    address: str
    table: Table


@pytest.fixture
def role() -> str:
    return "orders"


@pytest.fixture
def warmup_topic(stand: DockerCompose) -> str:
    topic = f"outbox-timeout-{uuid4().hex}"
    run_compose(
        stand,
        "exec",
        "-T",
        "kafka",
        "/opt/kafka/bin/kafka-topics.sh",
        "--bootstrap-server",
        "kafka:29092",
        "--create",
        "--topic",
        topic,
        "--partitions",
        "1",
        "--replication-factor",
        "1",
    )
    return topic


@pytest.fixture
def case(stand: DockerCompose, role: str) -> Iterator[Case]:
    port = stand.get_service_port("kafka", 9092)
    assert port is not None
    table = orders.outbox if role == "orders" else payments.outbox
    with migrated_database(stand, role) as (url, _):
        yield Case(url, f"127.0.0.1:{port}", table)


def new_event(role: str = "orders") -> Event:
    fields = {
        "event_id": uuid4(),
        "order_id": uuid4(),
        "correlation_id": uuid4(),
        "occurred_at": datetime.now(UTC),
        "schema_version": 1,
    }
    if role == "orders":
        return OrderCreated.model_validate(
            {
                **fields,
                "event_type": "order.created",
                "payload": OrderCreatedPayload(amount_minor=25, currency="EUR"),
            }
        )
    return PaymentCompleted.model_validate(
        {
            **fields,
            "event_type": "payment.completed",
            "payload": PaymentCompletedPayload(payment_id=uuid4()),
        }
    )


async def insert_event(
    engine: AsyncEngine,
    table: Table,
    event: Event,
    position: int = 0,
    *,
    topic: str | None = None,
) -> bytes:
    # Используем допустимое представление с нестандартным форматированием, чтобы заметить повторную сериализацию.
    payload = b" " + encode_event(event) + b"\n"
    async with engine.begin() as conn:
        await conn.execute(
            table.insert().values(
                event_id=event.event_id,
                order_id=event.order_id,
                topic=topic if topic is not None else event_topic(event),
                payload=payload,
                next_attempt_at=datetime(2020, 1, 1, tzinfo=UTC)
                + timedelta(seconds=position),
            )
        )
    return payload


async def read_entry(engine: AsyncEngine, table: Table, event_id: UUID) -> RowMapping:
    async with engine.connect() as conn:
        result = await conn.execute(select(table).where(table.c.event_id == event_id))
        return result.mappings().one()


@asynccontextmanager
async def live_sender(address: str) -> AsyncIterator[KafkaSender]:
    sender = KafkaSender(address)
    try:
        yield sender
    finally:
        await sender.close()


async def received(
    address: str,
    event: Event,
    payload: bytes,
    count: int = 1,
    *,
    topic: str | None = None,
) -> list[ConsumerRecord[bytes, bytes]]:
    consumer = AIOKafkaConsumer(  # type: ignore[no-untyped-call]
        topic if topic is not None else event_topic(event),
        bootstrap_servers=address,
        group_id=None,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
    )
    matches: list[ConsumerRecord[bytes, bytes]] = []
    async with asyncio.timeout(15), consumer:
        while len(matches) < count:
            record = await consumer.getone()
            if record.key == event_key(event):
                assert record.value == payload
                assert decode_event(record.value) == event
                matches.append(record)
    return matches


class PausedSender:
    def __init__(self, sender: MessageSender, *, after_ack: bool = False) -> None:
        self.sender = sender
        self.after_ack = after_ack
        self.reached = asyncio.Event()
        self.release = asyncio.Event()

    async def send(self, topic: str, key: bytes, payload: bytes) -> PublishAck:
        if self.after_ack:
            ack = await self.sender.send(topic, key, payload)
            self.reached.set()
            await self.release.wait()
            return ack
        self.reached.set()
        await self.release.wait()
        return await self.sender.send(topic, key, payload)


async def expire_lease(engine: AsyncEngine, table: Table, event_id: UUID) -> None:
    async with engine.begin() as conn:
        await conn.execute(
            table.update()
            .where(table.c.event_id == event_id)
            .values(lease_expires_at=func.statement_timestamp() - timedelta(seconds=1))
        )


@pytest.mark.parametrize("role", ["orders", "payments"])
def test_worker_publishes_to_kafka(case: Case, role: str) -> None:
    async def check() -> None:
        persistence = orders if role == "orders" else payments
        engine, sessions = persistence.create_database(case.url)
        event = new_event(role)
        try:
            payload = await insert_event(engine, case.table, event)
            async with asyncio.timeout(20), asyncio.TaskGroup() as tasks:
                task = tasks.create_task(
                    run_publisher(sessions, case.table, case.address)
                )
                try:
                    await received(case.address, event, payload)
                    while True:
                        entry = await read_entry(engine, case.table, event.event_id)
                        if entry.published_at is not None:
                            break
                        await asyncio.sleep(0.02)
                    assert entry.lease_token is entry.lease_expires_at is None
                    assert entry.attempts == 0
                finally:
                    task.cancel()
        finally:
            await engine.dispose()

    asyncio.run(check(), loop_factory=asyncio.SelectorEventLoop)


def test_publishers_skip_locked_rows_and_release_transaction_before_send(
    case: Case,
) -> None:
    async def check() -> None:
        engine, sessions = orders.create_database(case.url)
        first, second = new_event(), new_event()
        try:
            first_payload = await insert_event(engine, case.table, first)
            second_payload = await insert_event(engine, case.table, second, 1)
            async with asyncio.timeout(20), live_sender(case.address) as sender:
                async with (
                    live_sender(case.address) as second_sender,
                    asyncio.TaskGroup() as tasks,
                ):
                    paused = PausedSender(sender)
                    worker = OutboxPublisher(
                        PostgresOutbox(sessions, case.table), paused, PublishPolicy()
                    )
                    other = OutboxPublisher(
                        PostgresOutbox(sessions, case.table),
                        second_sender,
                        PublishPolicy(),
                    )
                    async with engine.begin() as locker:
                        await locker.execute(
                            select(case.table)
                            .where(case.table.c.event_id == first.event_id)
                            .with_for_update()
                        )
                        pending = tasks.create_task(worker.publish_once())
                        await paused.reached.wait()
                        async with engine.begin() as observer:
                            result = await observer.execute(
                                select(case.table)
                                .where(case.table.c.event_id == second.event_id)
                                .with_for_update(nowait=True)
                            )
                            row = result.mappings().one()
                            assert row.lease_token is not None
                            assert row.published_at is None
                        assert not await other.publish_once()
                    assert await other.publish_once()
                    paused.release.set()
                    assert await pending
                await received(case.address, first, first_payload)
                await received(case.address, second, second_payload)
            assert (await read_entry(engine, case.table, first.event_id)).published_at
            assert (await read_entry(engine, case.table, second.event_id)).published_at
        finally:
            await engine.dispose()

    asyncio.run(check(), loop_factory=asyncio.SelectorEventLoop)


@pytest.mark.parametrize("failure", ["unavailable", "timeout"])
def test_retry_preserves_original_event(
    case: Case, failure: str, warmup_topic: str
) -> None:
    async def check() -> None:
        engine, sessions = orders.create_database(case.url)
        event = new_event()
        store = PostgresOutbox(sessions, case.table)
        policy = PublishPolicy(retry_min=8, retry_max=10, publish_timeout=2)
        try:
            payload = await insert_event(engine, case.table, event, topic=warmup_topic)
            async with asyncio.timeout(20), live_sender(case.address) as healthy:
                if failure == "unavailable":
                    with socket.socket() as offline:
                        offline.bind(("127.0.0.1", 0))
                        address = f"127.0.0.1:{offline.getsockname()[1]}"
                        async with live_sender(address) as unavailable:
                            assert await OutboxPublisher(
                                store, unavailable, policy
                            ).publish_once()
                    deliveries = 1
                else:
                    await healthy.send(warmup_topic, b"warmup", b"warmup")
                    paused = PausedSender(healthy, after_ack=True)
                    assert await OutboxPublisher(store, paused, policy).publish_once()
                    assert paused.reached.is_set()
                    deliveries = 2
                entry = await read_entry(engine, case.table, event.event_id)
                assert entry.attempts == 1
                assert (
                    entry.lease_token
                    is entry.lease_expires_at
                    is entry.published_at
                    is None
                )
                assert entry.payload == payload
                assert not await OutboxPublisher(store, healthy, policy).publish_once()
                async with engine.begin() as conn:
                    db_time = await conn.scalar(select(func.statement_timestamp()))
                    assert db_time is not None
                    assert (
                        timedelta(0)
                        < entry.next_attempt_at - db_time
                        <= timedelta(seconds=8)
                    )
                    await conn.execute(
                        case.table.update()
                        .where(case.table.c.event_id == event.event_id)
                        .values(next_attempt_at=func.statement_timestamp())
                    )
                assert await OutboxPublisher(store, healthy, policy).publish_once()
                records = await received(
                    case.address, event, payload, deliveries, topic=warmup_topic
                )
                assert records[-1].partition == records[0].partition
                assert records[-1].offset >= records[0].offset + deliveries - 1
                entry = await read_entry(engine, case.table, event.event_id)
                assert entry.published_at and entry.attempts == 1
        finally:
            await engine.dispose()

    asyncio.run(check(), loop_factory=asyncio.SelectorEventLoop)


def test_real_broker_timeout_and_recovery(
    case: Case,
    stand: DockerCompose,
    caplog: pytest.LogCaptureFixture,
    warmup_topic: str,
) -> None:
    async def check() -> None:
        engine, sessions = orders.create_database(case.url)
        event = new_event()
        store = PostgresOutbox(sessions, case.table)
        try:
            payload = await insert_event(engine, case.table, event, topic=warmup_topic)
            async with asyncio.timeout(25), live_sender(case.address) as sender:
                await sender.send(warmup_topic, b"warmup", b"warmup")
                run_compose(stand, "pause", "kafka")
                try:
                    worker = OutboxPublisher(
                        store, sender, PublishPolicy(publish_timeout=0.75)
                    )
                    assert await worker.publish_once()
                    assert any(
                        getattr(record, "reason", None) == "TimeoutError"
                        for record in caplog.records
                    )
                    assert (
                        "Kafka producer stop did not complete, forcing close"
                        in caplog.messages
                    )
                    entry = await read_entry(engine, case.table, event.event_id)
                    assert entry.attempts == 1
                    assert (
                        entry.lease_token
                        is entry.lease_expires_at
                        is entry.published_at
                        is None
                    )
                finally:
                    run_compose(stand, "unpause", "kafka")
                async with engine.begin() as conn:
                    await conn.execute(
                        case.table.update()
                        .where(case.table.c.event_id == event.event_id)
                        .values(next_attempt_at=func.statement_timestamp())
                    )
                assert await OutboxPublisher(
                    store, sender, PublishPolicy()
                ).publish_once()
                await received(case.address, event, payload, topic=warmup_topic)
                assert (
                    await read_entry(engine, case.table, event.event_id)
                ).published_at
        finally:
            await engine.dispose()

    asyncio.run(check(), loop_factory=asyncio.SelectorEventLoop)


def test_expired_lease_rejects_both_updates_before_reclaim(case: Case) -> None:
    async def check() -> None:
        engine, sessions = orders.create_database(case.url)
        store = PostgresOutbox(sessions, case.table)
        event = new_event()
        try:
            async with asyncio.timeout(10):
                await insert_event(engine, case.table, event)
                claim = await store.claim(PublishPolicy().lease_seconds)
                assert claim is not None
                await expire_lease(engine, case.table, event.event_id)
                expired = await read_entry(engine, case.table, event.event_id)
                assert expired.lease_token == claim.lease_token
                assert not await store.mark_published(claim)
                assert not await store.reschedule(claim, 1)
                assert await read_entry(engine, case.table, event.event_id) == expired
        finally:
            await engine.dispose()

    asyncio.run(check(), loop_factory=asyncio.SelectorEventLoop)


@pytest.mark.parametrize("after_ack", [False, True])
def test_cancelled_publisher_recovers_lease_and_fences_old_owner(
    case: Case, after_ack: bool
) -> None:
    async def check() -> None:
        engine, sessions = orders.create_database(case.url)
        event = new_event()
        store = PostgresOutbox(sessions, case.table)
        policy = PublishPolicy()
        try:
            payload = await insert_event(engine, case.table, event)
            async with asyncio.timeout(20), live_sender(case.address) as sender:
                paused = PausedSender(sender, after_ack=after_ack)
                async with asyncio.TaskGroup() as tasks:
                    task = tasks.create_task(
                        OutboxPublisher(store, paused, policy).publish_once()
                    )
                    await paused.reached.wait()
                    before = await read_entry(engine, case.table, event.event_id)
                    assert (
                        before.published_at is None and before.lease_token is not None
                    )
                    task.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await task
                assert await read_entry(engine, case.table, event.event_id) == before
                assert await store.claim(policy.lease_seconds) is None
                await expire_lease(engine, case.table, event.event_id)
                replacement = await store.claim(policy.lease_seconds)
                assert (
                    replacement is not None
                    and replacement.lease_token != before.lease_token
                )
                assert replacement.correlation_id == event.correlation_id
                stale = replace(replacement, lease_token=before.lease_token)
                assert not await store.mark_published(stale)
                assert not await store.reschedule(stale, 1)
                entry = await read_entry(engine, case.table, event.event_id)
                assert entry.lease_token == replacement.lease_token
                assert entry.published_at is None and entry.attempts == 0
                async with live_sender(case.address) as fresh_sender:
                    await fresh_sender.send(
                        replacement.topic, event_key(event), replacement.payload
                    )
                assert await store.mark_published(replacement)
                records = await received(
                    case.address, event, payload, 2 if after_ack else 1
                )
                if after_ack:
                    assert records[0].partition == records[1].partition
                    assert records[0].offset < records[1].offset
                entry = await read_entry(engine, case.table, event.event_id)
                assert entry.published_at is not None
                assert entry.lease_token is entry.lease_expires_at is None
        finally:
            await engine.dispose()

    asyncio.run(check(), loop_factory=asyncio.SelectorEventLoop)
