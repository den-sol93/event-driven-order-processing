"""Проверки переходов состояния заказов и подтвержденных смещений с PostgreSQL и Kafka."""

import asyncio
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from uuid import UUID, uuid4

import pytest
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from aiokafka.structs import RecordMetadata
from conftest import migrated_database, run_compose
from sqlalchemy import URL, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from testcontainers.compose import DockerCompose

from event_contracts.codec import encode_event, event_key
from event_contracts.schemas import (
    PaymentCompleted,
    PaymentCompletedPayload,
    PaymentFailed,
    PaymentFailedPayload,
)
from kafka_consumer.consumer import ConsumerReadiness, create_consumer
from order_service.application import Order, OrderService
from order_service.consumer import ORDER_GROUP, ApplyResult, OrderResultConsumer
from order_service.payment_results import ApplyPaymentResult
from order_service.persistence import create_database, orders, processed_events
from order_service.repository import postgres_transactions
from order_service.result_repository import postgres_result_transactions


@dataclass(frozen=True)
class Case:
    url: URL
    address: str
    topic: str


@pytest.fixture
def case(stand: DockerCompose) -> Iterator[Case]:
    port = stand.get_service_port("kafka", 9092)
    assert port is not None
    topic = f"order-result-test-{uuid4().hex}"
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
        "2",
        "--replication-factor",
        "1",
    )
    with migrated_database(stand, "orders") as (url, _):
        yield Case(url, f"127.0.0.1:{port}", topic)


@asynccontextmanager
async def database(
    case: Case,
) -> AsyncIterator[tuple[AsyncEngine, async_sessionmaker[AsyncSession]]]:
    engine, sessions = create_database(case.url)
    try:
        yield engine, sessions
    finally:
        await engine.dispose()


@asynccontextmanager
async def connected(
    case: Case, apply: ApplyResult
) -> AsyncIterator[OrderResultConsumer]:
    client = create_consumer(case.address, group_id=case.topic, client_id=case.topic)
    adapter = OrderResultConsumer(client, apply, ConsumerReadiness(), topic=case.topic)
    try:
        await client.start()  # type: ignore[no-untyped-call]
        yield adapter
    finally:
        await client.stop()  # type: ignore[no-untyped-call]


def new_result(
    order: Order, *, succeeded: bool = True
) -> PaymentCompleted | PaymentFailed:
    common = dict(
        event_id=uuid4(),
        order_id=order.order_id,
        correlation_id=order.correlation_id,
        occurred_at=datetime.now(UTC),
        schema_version=1,
    )
    if succeeded:
        return PaymentCompleted.model_validate(
            {
                **common,
                "event_type": "payment.completed",
                "payload": PaymentCompletedPayload(payment_id=uuid4()),
            }
        )
    return PaymentFailed.model_validate(
        {
            **common,
            "event_type": "payment.failed",
            "payload": PaymentFailedPayload(
                payment_id=uuid4(), reason_code="simulated_decline"
            ),
        }
    )


def producer(case: Case) -> AIOKafkaProducer:
    return AIOKafkaProducer(  # type: ignore[no-untyped-call]
        bootstrap_servers=case.address, acks="all", enable_idempotence=True
    )


async def deliver(
    sender: AIOKafkaProducer,
    case: Case,
    event: PaymentCompleted | PaymentFailed,
    *,
    partition: int = 0,
    payload: bytes | None = None,
    key: bytes | None = None,
) -> RecordMetadata:
    result: RecordMetadata = await sender.send_and_wait(  # type: ignore[no-untyped-call]
        case.topic,
        encode_event(event) if payload is None else payload,
        key=event_key(event) if key is None else key,
        partition=partition,
    )
    return result


async def committed(client: AIOKafkaConsumer, partition: TopicPartition) -> int | None:
    offset: int | None = await client.committed(partition)  # type: ignore[no-untyped-call]
    return offset


async def statuses(engine: AsyncEngine) -> dict[UUID, str]:
    async with engine.connect() as observer:
        result = await observer.execute(select(orders.c.id, orders.c.status))
        return {row.id: row.status for row in result}


async def markers(engine: AsyncEngine) -> set[UUID]:
    async with engine.connect() as observer:
        rows = await observer.execute(select(processed_events))
        result = rows.mappings().all()
        assert all(row.consumer_name == ORDER_GROUP for row in result)
        return {row.event_id for row in result}


def test_both_terminal_statuses_survive_replay_and_conflicting_results(
    case: Case, caplog: pytest.LogCaptureFixture
) -> None:
    async def check() -> None:
        async with asyncio.timeout(30), database(case) as (engine, sessions):
            service = OrderService(postgres_transactions(sessions))
            paid, declined = (
                await service.create_order(25, "RUB"),
                await service.create_order(25, "USD"),
            )
            complete, fail = new_result(paid), new_result(declined, succeeded=False)
            late_failure, late_success = (
                new_result(paid, succeeded=False),
                new_result(declined),
            )
            service_results = ApplyPaymentResult(
                postgres_result_transactions(sessions, ORDER_GROUP)
            )
            events = complete, complete, late_failure, fail, fail, late_success
            async with producer(case) as sender:
                written = [await deliver(sender, case, event) for event in events]
            partition = TopicPartition(case.topic, 0)
            async with connected(case, service_results.apply) as adapter:
                for index, record in enumerate(written):
                    await adapter.consume_one()
                    assert (
                        await committed(adapter.consumer, partition)
                        == record.offset + 1
                    )
                    assert await statuses(engine) == {
                        paid.order_id: "paid",
                        declined.order_id: "pending_payment"
                        if index < 3
                        else "payment_failed",
                    }
            assert await markers(engine) == {event.event_id for event in events}
            entries = [
                entry
                for entry in caplog.records
                if entry.msg == "Conflicting payment result ignored"
            ]
            assert {entry.__dict__["event_id"] for entry in entries} == {
                str(late_failure.event_id),
                str(late_success.event_id),
            }

    asyncio.run(check(), loop_factory=asyncio.SelectorEventLoop)


@pytest.mark.parametrize("invalid", ["envelope", "unknown-order", "key"])
def test_invalid_result_blocks_its_partition_without_advancing_offset(
    case: Case,
    invalid: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    async def check() -> None:
        async with asyncio.timeout(30), database(case) as (engine, sessions):
            service = OrderService(postgres_transactions(sessions))
            earlier = await service.create_order(25, "EUR")
            later = await service.create_order(25, "EUR")
            other = await service.create_order(25, "EUR")
            command = ApplyPaymentResult(
                postgres_result_transactions(sessions, ORDER_GROUP)
            )
            first, second = TopicPartition(case.topic, 0), TopicPartition(case.topic, 1)
            before, after, unaffected = (
                new_result(earlier),
                new_result(later),
                new_result(other),
            )
            target = (
                replace(later, order_id=uuid4())
                if invalid == "unknown-order"
                else later
            )
            poison = new_result(target)
            async with producer(case) as sender:
                previous = await deliver(sender, case, before)
                blocked = await deliver(
                    sender,
                    case,
                    poison,
                    payload=b'{"schema_version":true}'
                    if invalid == "envelope"
                    else None,
                    key=b"wrong-key" if invalid == "key" else None,
                )
                queued = await deliver(sender, case, after)
                independent = await deliver(sender, case, unaffected, partition=1)
            async with connected(case, command.apply) as adapter:
                for _ in range(3):
                    await adapter.consume_one()
                assert not adapter.assignment.readiness.ready
                assert adapter.consumer.paused() == {first}  # type: ignore[no-untyped-call]
                assert not await adapter.consumer.getmany(timeout_ms=200)
                assert (
                    await committed(adapter.consumer, first)
                    == previous.offset + 1
                    == blocked.offset
                )
                assert (
                    await committed(adapter.consumer, second) == independent.offset + 1
                )
            async with connected(case, command.apply) as adapter:
                await adapter.consume_one()
                assert not adapter.assignment.readiness.ready
                assert await committed(adapter.consumer, first) == blocked.offset
            assert await statuses(engine) == {
                earlier.order_id: "paid",
                later.order_id: "pending_payment",
                other.order_id: "paid",
            }
            assert await markers(engine) == {before.event_id, unaffected.event_id}
            block = next(
                record
                for record in caplog.records
                if record.message == "Event blocked its partition"
            )
            context = vars(block)
            assert (context["topic"], context["partition"], context["offset"]) == (
                case.topic,
                first.partition,
                blocked.offset,
            )
            if invalid == "unknown-order":
                assert context["event_id"] == str(poison.event_id)
                async with engine.begin() as writer:
                    await writer.execute(
                        orders.insert().values(
                            id=target.order_id,
                            correlation_id=target.correlation_id,
                            amount_minor=target.amount_minor,
                            currency=target.currency,
                        )
                    )
                async with connected(case, command.apply) as adapter:
                    await adapter.consume_one()
                    assert (
                        await committed(adapter.consumer, first) == blocked.offset + 1
                    )
                    await adapter.consume_one()
                    assert await committed(adapter.consumer, first) == queued.offset + 1
                    assert adapter.assignment.readiness.ready
                assert set((await statuses(engine)).values()) == {"paid"}
                assert await markers(engine) == {
                    before.event_id,
                    unaffected.event_id,
                    poison.event_id,
                    after.event_id,
                }

    asyncio.run(check(), loop_factory=asyncio.SelectorEventLoop)


def test_failed_status_update_rolls_back_marker_and_leaves_result_for_replay(
    case: Case,
) -> None:
    async def check() -> None:
        async with asyncio.timeout(30), database(case) as (engine, sessions):
            service = OrderService(postgres_transactions(sessions))
            order = await service.create_order(25, "USD")
            result = new_result(order)
            apply = ApplyPaymentResult(
                postgres_result_transactions(sessions, ORDER_GROUP)
            )
            partition = TopicPartition(case.topic, 0)
            async with engine.begin() as conn:
                await conn.exec_driver_sql(
                    "ALTER TABLE orders ADD CONSTRAINT reject_paid CHECK (status <> 'paid')"
                )
            async with producer(case) as sender:
                written = await deliver(sender, case, result)
            async with connected(case, apply.apply) as adapter:
                with pytest.raises(IntegrityError, match="reject_paid"):
                    await adapter.consume_one()
                assert await committed(adapter.consumer, partition) is None
                assert await statuses(engine) == {order.order_id: "pending_payment"}
                assert not await markers(engine)
            async with engine.begin() as conn:
                await conn.exec_driver_sql(
                    "ALTER TABLE orders DROP CONSTRAINT reject_paid"
                )
            async with connected(case, apply.apply) as adapter:
                await adapter.consume_one()
                assert (
                    await committed(adapter.consumer, partition) == written.offset + 1
                )
                assert await statuses(engine) == {order.order_id: "paid"}
                assert await markers(engine) == {result.event_id}

    asyncio.run(check(), loop_factory=asyncio.SelectorEventLoop)
