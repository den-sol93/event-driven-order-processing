"""Проверки транзакций оплаты и смещений потребителя с PostgreSQL и Kafka."""

import asyncio
import multiprocessing
from collections.abc import AsyncIterator, Callable, Iterator
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from functools import partial
from typing import Protocol
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from aiokafka.errors import (
    IllegalGenerationError,
    KafkaConnectionError,
    RebalanceInProgressError,
    UnknownMemberIdError,
)
from aiokafka.protocol.commit import OffsetCommitRequest
from aiokafka.structs import RecordMetadata
from conftest import migrated_database, run_compose
from sqlalchemy import URL, func, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from testcontainers.compose import DockerCompose

from event_contracts.codec import PAYMENTS_TOPIC, decode_event, encode_event, event_key
from event_contracts.schemas import (
    OrderCreated,
    OrderCreatedPayload,
    PaymentCompleted,
    PaymentFailed,
)
from kafka_consumer import consumer as consumer_module
from kafka_consumer.consumer import ConsumerReadiness, OwnershipLost
from order_service import persistence as order_db
from outbox_publisher.application import OutboxMessage, OutboxPublisher, PublishPolicy
from outbox_publisher.kafka import KafkaSender
from outbox_publisher.postgres import PostgresOutbox
from payment_service.application import OrderRequest, PaymentService, PaymentTransaction
from payment_service.consumer import (
    PAYMENT_GROUP,
    PaymentConsumer,
    ProcessOrder,
    create_consumer,
)
from payment_service.persistence import (
    create_database,
    outbox,
    payments,
    processed_events,
)
from payment_service.repository import postgres_transactions


@dataclass(frozen=True)
class Case:
    url: URL
    address: str
    topic: str


@pytest.fixture
def partition_count() -> int:
    return 1


@pytest.fixture
def case(stand: DockerCompose, partition_count: int) -> Iterator[Case]:
    port = stand.get_service_port("kafka", 9092)
    assert port is not None
    topic = f"payment-test-{uuid4().hex}"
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
        str(partition_count),
        "--replication-factor",
        "1",
    )
    with migrated_database(stand, "payments") as (url, _):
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


def new_order(*, fails: bool = False) -> OrderCreated:
    order_id = UUID(int=(uuid4().int & ~1) | int(fails))
    return OrderCreated(
        event_id=uuid4(),
        order_id=order_id,
        correlation_id=uuid4(),
        schema_version=1,
        occurred_at=datetime.now(UTC),
        event_type="order.created",
        payload=OrderCreatedPayload(amount_minor=1250, currency="EUR"),
    )


def producer(case: Case) -> AIOKafkaProducer:
    return AIOKafkaProducer(  # type: ignore[no-untyped-call]
        bootstrap_servers=case.address, acks="all", enable_idempotence=True
    )


async def send_order(
    sender: AIOKafkaProducer, case: Case, order: OrderCreated, *, partition: int = 0
) -> RecordMetadata:
    record: RecordMetadata = await sender.send_and_wait(  # type: ignore[no-untyped-call]
        case.topic, encode_event(order), key=event_key(order), partition=partition
    )
    return record


@asynccontextmanager
async def connected(
    case: Case, process: ProcessOrder, *, client_id: str = "payment-test"
) -> AsyncIterator[PaymentConsumer]:
    client = create_consumer(case.address, group_id=case.topic, client_id=client_id)
    adapter = PaymentConsumer(client, process, ConsumerReadiness(), topic=case.topic)
    try:
        await client.start()  # type: ignore[no-untyped-call]
        yield adapter
    finally:
        await client.stop()  # type: ignore[no-untyped-call]


def service_for(sessions: async_sessionmaker[AsyncSession]) -> PaymentService:
    return PaymentService(postgres_transactions(sessions, PAYMENT_GROUP))


async def confirmed(client: AIOKafkaConsumer, partition: TopicPartition) -> int | None:
    offset: int | None = await client.committed(partition)  # type: ignore[no-untyped-call]
    return offset


def paused(client: AIOKafkaConsumer) -> set[TopicPartition]:
    partitions: set[TopicPartition] = client.paused()  # type: ignore[no-untyped-call]
    return partitions


async def counts(engine: AsyncEngine) -> tuple[int, int, int]:
    async with engine.connect() as observer:
        return (
            len((await observer.execute(select(payments.c.id))).all()),
            len((await observer.execute(select(outbox.c.event_id))).all()),
            len((await observer.execute(select(processed_events.c.event_id))).all()),
        )


@contextmanager
def worker_process(
    target: Callable[[ProcessSignal], None],
) -> Iterator[tuple[ProcessSignal, Callable[[], None]]]:
    context = multiprocessing.get_context("spawn")
    receive, notify = context.Pipe(duplex=False)
    with receive, notify:
        worker = context.Process(target=target, args=(notify,))
        worker.start()
        notify.close()

        def kill() -> None:
            worker.kill()
            worker.join(timeout=10)
            assert worker.exitcode not in (0, None)

        try:
            yield receive, kill
        finally:
            if worker.is_alive():
                kill()
            worker.close()


class ProcessSignal(Protocol):
    def poll(self, timeout: float, /) -> bool: ...
    def recv_bytes(self) -> bytes: ...
    def send_bytes(self, data: bytes, /) -> None: ...


async def wait_for_crash_point(receive: ProcessSignal) -> None:
    assert await asyncio.to_thread(receive.poll, 20), "worker did not reach crash point"
    assert receive.recv_bytes() == b"ready"


async def broker_offset(case: Case, partition: TopicPartition) -> int | None:
    observer = AIOKafkaConsumer(  # type: ignore[no-untyped-call]
        bootstrap_servers=case.address, group_id=case.topic, enable_auto_commit=False
    )
    async with observer:
        return await confirmed(observer, partition)


def payment_until_killed(case: Case, after_commit: bool, notify: ProcessSignal) -> None:
    async def pause() -> None:
        notify.send_bytes(b"ready")
        await asyncio.Future[None]()

    async def run() -> None:
        async with database(case) as (_, sessions):
            transactions = postgres_transactions(sessions, PAYMENT_GROUP)

            @asynccontextmanager
            async def gated_transaction() -> AsyncIterator[PaymentTransaction]:
                async with transactions() as transaction:
                    yield transaction
                    if not after_commit:
                        await pause()

            service = PaymentService(gated_transaction)

            async def process(request: OrderRequest) -> None:
                await service.process(request)
                await pause()

            async with connected(case, process, client_id="payment-crash") as adapter:
                await adapter.consume_one()

    asyncio.run(run(), loop_factory=asyncio.SelectorEventLoop)


@pytest.mark.parametrize(
    "after_commit", [False, True], ids=["before-commit", "after-commit"]
)
def test_killed_payment_worker_replays_and_drains_backlog(
    case: Case, after_commit: bool
) -> None:
    async def check() -> None:
        async with asyncio.timeout(60), database(case) as (engine, sessions):
            order, backlog = new_order(), new_order()
            partition = TopicPartition(case.topic, 0)
            async with producer(case) as sender:
                first = await send_order(sender, case, order)
                queued = await send_order(sender, case, backlog)
            expected = (1, 1, 1) if after_commit else (0, 0, 0)
            with worker_process(partial(payment_until_killed, case, after_commit)) as (
                phase,
                kill,
            ):
                await wait_for_crash_point(phase)
                assert await counts(engine) == expected
                assert await broker_offset(case, partition) is None
                kill()
            assert await counts(engine) == expected
            assert await broker_offset(case, partition) is None
            async with engine.connect() as observer:
                original_result = await observer.scalar(select(outbox.c.event_id))
            async with connected(case, service_for(sessions).process) as adapter:
                await adapter.consume_one()
                assert await confirmed(adapter.consumer, partition) == first.offset + 1
                assert await counts(engine) == (1, 1, 1)
                if after_commit:
                    async with engine.connect() as observer:
                        assert (
                            await observer.scalar(select(outbox.c.event_id))
                            == original_result
                        )
                await adapter.consume_one()
                assert await confirmed(adapter.consumer, partition) == queued.offset + 1
            assert await counts(engine) == (2, 2, 2)
            async with engine.connect() as observer:
                assert set(await observer.scalars(select(payments.c.order_id))) == {
                    order.order_id,
                    backlog.order_id,
                }

    asyncio.run(check(), loop_factory=asyncio.SelectorEventLoop)


def publisher_until_killed(url: URL, address: str, notify: ProcessSignal) -> None:
    class PauseAfterAck(PostgresOutbox):
        async def mark_published(self, message: OutboxMessage) -> bool:
            notify.send_bytes(b"ready")
            return await asyncio.Future[bool]()

    async def run() -> None:
        engine, sessions = order_db.create_database(url)
        sender = KafkaSender(address)
        try:
            await OutboxPublisher(
                PauseAfterAck(sessions, order_db.outbox), sender, PublishPolicy()
            ).publish_once()
        finally:
            await sender.close()
            await engine.dispose()

    asyncio.run(run(), loop_factory=asyncio.SelectorEventLoop)


def test_killed_publisher_after_ack_replays_identical_event_with_one_payment(
    stand: DockerCompose,
    case: Case,
) -> None:
    async def check(url: URL) -> None:
        orders, sessions = order_db.create_database(url)
        sender = KafkaSender(case.address)
        event = new_order()
        table = order_db.outbox
        payload = encode_event(event)
        try:
            async with (
                asyncio.timeout(45),
                database(case) as (engine, payment_sessions),
            ):
                async with orders.begin() as writer:
                    await writer.execute(
                        table.insert().values(
                            order_id=event.order_id,
                            event_id=event.event_id,
                            topic=case.topic,
                            payload=payload,
                        )
                    )
                with worker_process(
                    partial(publisher_until_killed, url, case.address)
                ) as (
                    phase,
                    kill,
                ):
                    await wait_for_crash_point(phase)
                    kill()
                async with orders.connect() as observer:
                    entry = (await observer.execute(select(table))).mappings().one()
                    assert entry.published_at is None and entry.lease_token is not None
                store = PostgresOutbox(sessions, table)
                policy = PublishPolicy()
                assert await store.claim(policy.lease_seconds) is None

                partition = TopicPartition(case.topic, 0)
                subscriber = AIOKafkaConsumer(  # type: ignore[no-untyped-call]
                    case.topic,
                    bootstrap_servers=case.address,
                    auto_offset_reset="earliest",
                    enable_auto_commit=False,
                )
                async with subscriber:
                    first = await subscriber.getone()
                    assert (first.key, first.value) == (event_key(event), payload)
                    async with orders.begin() as writer:
                        await writer.execute(
                            update(table).values(lease_expires_at=func.now())
                        )
                    assert await OutboxPublisher(store, sender, policy).publish_once()
                    replay = await subscriber.getone()
                    assert replay.offset > first.offset
                    assert (replay.partition, replay.key, replay.value) == (
                        first.partition,
                        first.key,
                        first.value,
                    )
                async with orders.connect() as observer:
                    entry = (await observer.execute(select(table))).mappings().one()
                    assert entry.published_at is not None and entry.lease_token is None
                async with connected(
                    case, service_for(payment_sessions).process
                ) as adapter:
                    await adapter.consume_one()
                    assert (
                        await confirmed(adapter.consumer, partition) == first.offset + 1
                    )
                    await adapter.consume_one()
                    assert (
                        await confirmed(adapter.consumer, partition)
                        == replay.offset + 1
                    )
                assert await counts(engine) == (1, 1, 1)
        finally:
            await sender.close()
            await orders.dispose()

    with migrated_database(stand, "orders") as (url, _):
        asyncio.run(check(url), loop_factory=asyncio.SelectorEventLoop)


def test_payment_results_and_duplicate_offsets(case: Case) -> None:
    async def check() -> None:
        async with asyncio.timeout(30), database(case) as (engine, sessions):
            service = service_for(sessions)
            success, failure = new_order(), new_order(fails=True)
            async with producer(case) as sender:
                written = [
                    await send_order(sender, case, order)
                    for order in (success, success, failure)
                ]
            partition = TopicPartition(case.topic, 0)
            async with connected(case, service.process) as adapter:
                for record in written:
                    await adapter.consume_one()
                    assert (
                        await confirmed(adapter.consumer, partition)
                        == record.offset + 1
                    )
            assert await counts(engine) == (2, 2, 2)

            results = AIOKafkaConsumer(  # type: ignore[no-untyped-call]
                PAYMENTS_TOPIC,
                bootstrap_servers=case.address,
                group_id=None,
                enable_auto_commit=False,
                auto_offset_reset="latest",
            )
            publisher_sender = KafkaSender(case.address)
            try:
                async with results:
                    partitions = results.assignment()  # type: ignore[no-untyped-call]
                    await results.seek_to_end(*partitions)  # type: ignore[no-untyped-call]
                    publisher = OutboxPublisher(
                        PostgresOutbox(sessions, outbox),
                        publisher_sender,
                        PublishPolicy(),
                    )
                    assert await publisher.publish_once()
                    assert await publisher.publish_once()
                    assert not await publisher.publish_once()
                    delivered = [await results.getone(), await results.getone()]
            finally:
                await publisher_sender.close()
            envelopes = {}
            for delivery in delivered:
                assert isinstance(delivery.value, bytes)
                event = decode_event(delivery.value)
                envelopes[event.order_id] = event
            assert {record.key for record in delivered} == {
                event_key(success),
                event_key(failure),
            }
            assert envelopes[success.order_id].event_type == "payment.completed"
            decline = envelopes[failure.order_id]
            assert isinstance(decline, PaymentFailed)
            assert decline.payload.reason_code == "simulated_decline"
            async with engine.connect() as observer:
                for order in success, failure:
                    payment = (
                        (
                            await observer.execute(
                                select(payments).where(
                                    payments.c.order_id == order.order_id
                                )
                            )
                        )
                        .mappings()
                        .one()
                    )
                    envelope = envelopes[order.order_id]
                    assert isinstance(envelope, (PaymentCompleted, PaymentFailed))
                    assert payment.status == (
                        "failed" if order is failure else "completed"
                    )
                    assert payment.amount_minor == order.payload.amount_minor
                    assert payment.currency == order.payload.currency
                    assert payment.id == envelope.payload.payment_id
                    assert (
                        payment.correlation_id
                        == envelope.correlation_id
                        == order.correlation_id
                    )
                    assert envelope.event_id != order.event_id
                    assert (
                        await observer.scalar(
                            select(outbox.c.published_at).where(
                                outbox.c.event_id == envelope.event_id
                            )
                        )
                        is not None
                    )

    asyncio.run(check(), loop_factory=asyncio.SelectorEventLoop)


def test_concurrent_transactions_commit_both_distinct_input_markers(case: Case) -> None:
    async def check() -> None:
        async with asyncio.timeout(20), database(case) as (engine, sessions):
            first = OrderRequest(uuid4(), uuid4(), uuid4(), 1250, "USD")
            second = replace(first, event_id=uuid4(), correlation_id=uuid4())
            both_entered, release = asyncio.Event(), asyncio.Event()
            entered = 0

            async def synchronized_simulator(_: UUID) -> None:
                nonlocal entered
                entered += 1
                if entered == 2:
                    both_entered.set()
                await release.wait()

            service = PaymentService(
                postgres_transactions(sessions, PAYMENT_GROUP), synchronized_simulator
            )
            async with asyncio.TaskGroup() as tasks:
                tasks.create_task(service.process(first))
                tasks.create_task(service.process(second))
                await both_entered.wait()
                assert await counts(engine) == (0, 0, 0)
                release.set()
            assert await counts(engine) == (1, 1, 2)
            async with engine.connect() as observer:
                markers = await observer.execute(select(processed_events.c.event_id))
                assert set(markers.scalars()) == {first.event_id, second.event_id}
                payment = (await observer.execute(select(payments))).mappings().one()
                payload = await observer.scalar(select(outbox.c.payload))
                assert isinstance(payload, bytes)
                envelope = decode_event(payload)
                assert payment.order_id == envelope.order_id == first.order_id
                assert payment.correlation_id == envelope.correlation_id
                assert envelope.correlation_id in {
                    first.correlation_id,
                    second.correlation_id,
                }

    asyncio.run(check(), loop_factory=asyncio.SelectorEventLoop)


def test_outbox_error_rolls_back_and_keeps_earlier_offset(case: Case) -> None:
    async def check() -> None:
        async with asyncio.timeout(30), database(case) as (engine, sessions):
            service = service_for(sessions)
            first, second = new_order(), new_order()
            partition = TopicPartition(case.topic, 0)
            async with producer(case) as sender:
                earlier = await send_order(sender, case, first)
                later = await send_order(sender, case, second)
            async with engine.begin() as conn:
                await conn.exec_driver_sql(
                    "ALTER TABLE outbox ADD CONSTRAINT fail_outbox CHECK (false)"
                )
            async with connected(case, service.process) as adapter:
                with pytest.raises(IntegrityError, match="fail_outbox"):
                    await adapter.consume_one()
                assert await confirmed(adapter.consumer, partition) is None
                assert await counts(engine) == (0, 0, 0)
            async with engine.begin() as conn:
                await conn.exec_driver_sql(
                    "ALTER TABLE outbox DROP CONSTRAINT fail_outbox"
                )
            async with connected(case, service.process) as adapter:
                await adapter.consume_one()
                assert (
                    await confirmed(adapter.consumer, partition) == earlier.offset + 1
                )
                async with engine.connect() as observer:
                    assert (
                        await observer.execute(select(payments.c.order_id))
                    ).scalar_one() == first.order_id
                await adapter.consume_one()
                assert await confirmed(adapter.consumer, partition) == later.offset + 1
                assert await counts(engine) == (2, 2, 2)

    asyncio.run(check(), loop_factory=asyncio.SelectorEventLoop)


def test_commit_error_after_database_commit_replays_without_new_effect(
    case: Case,
) -> None:
    async def check() -> None:
        async with asyncio.timeout(30), database(case) as (engine, sessions):
            service = service_for(sessions)
            order = new_order()
            partition = TopicPartition(case.topic, 0)
            async with producer(case) as sender:
                record = await send_order(sender, case, order)
            async with connected(case, service.process) as adapter:

                async def failed_commit(offsets: dict[TopicPartition, int]) -> None:
                    assert offsets == {partition: record.offset + 1}
                    assert await counts(engine) == (1, 1, 1)
                    raise KafkaConnectionError(
                        "injected commit failure after DB commit"
                    )

                with pytest.MonkeyPatch.context() as patch:
                    patch.setattr(adapter.consumer, "commit", failed_commit)
                    with pytest.raises(
                        KafkaConnectionError, match="injected commit failure"
                    ):
                        await adapter.consume_one()
                assert await confirmed(adapter.consumer, partition) is None
            async with engine.connect() as observer:
                before = (
                    await observer.execute(select(outbox.c.event_id))
                ).scalar_one()
            replay = AsyncMock(side_effect=service.process)
            async with connected(case, replay) as adapter:
                await adapter.consume_one()
                assert await confirmed(adapter.consumer, partition) == record.offset + 1
            assert (
                replay.await_args is not None
                and replay.await_args.args[0].event_id == order.event_id
            )
            assert await counts(engine) == (1, 1, 1)
            async with engine.connect() as observer:
                assert (
                    await observer.execute(select(outbox.c.event_id))
                ).scalar_one() == before

    asyncio.run(check(), loop_factory=asyncio.SelectorEventLoop)


def test_partition_revocation_leaves_committed_payment_for_replay(case: Case) -> None:
    async def check() -> None:
        async with asyncio.timeout(35), database(case) as (engine, sessions):
            service = service_for(sessions)
            order = new_order()
            partition = TopicPartition(case.topic, 0)
            async with producer(case) as sender:
                record = await send_order(sender, case, order)
            database_committed, release = asyncio.Event(), asyncio.Event()

            async def pause_before_ack(request: OrderRequest) -> None:
                await service.process(request)
                database_committed.set()
                await release.wait()

            async with connected(case, pause_before_ack, client_id="z-original") as old:
                blocked_commit = AsyncMock()
                with pytest.MonkeyPatch.context() as patch:
                    patch.setattr(old.consumer, "commit", blocked_commit)

                    async def process_before_rebalance() -> None:
                        with pytest.raises(OwnershipLost):
                            await old.consume_one()

                    async with asyncio.TaskGroup() as tasks:
                        task = tasks.create_task(process_before_rebalance())
                        await database_committed.wait()
                        assert await counts(engine) == (1, 1, 1)
                        async with connected(
                            case, service.process, client_id="a-replacement"
                        ) as new:
                            assert partition in new.assignment.partitions
                            assert partition not in old.assignment.partitions
                            release.set()
                            await task
                            blocked_commit.assert_not_awaited()
                            assert await confirmed(new.consumer, partition) is None
                            await new.consume_one()
                            assert (
                                await confirmed(new.consumer, partition)
                                == record.offset + 1
                            )
                        assert await counts(engine) == (1, 1, 1)

    asyncio.run(check(), loop_factory=asyncio.SelectorEventLoop)


def test_rebalance_during_driver_commit_fences_inflight_request(case: Case) -> None:
    async def check() -> None:
        async with asyncio.timeout(35), database(case) as (engine, sessions):
            service = service_for(sessions)
            partition = TopicPartition(case.topic, 0)
            async with producer(case) as sender:
                record = await send_order(sender, case, new_order())
            request_ready, release = asyncio.Event(), asyncio.Event()
            inflight: list[asyncio.Task[object]] = []

            async with connected(case, service.process, client_id="z-original") as old:
                # Вставляем задержку внутри защищённой попытки commit после того,
                # как aiokafka сформировал запрос с номером поколения группы.
                coordinator = getattr(old.consumer, "_coordinator")
                send_request = coordinator._send_req

                async def hold_commit(request: object) -> object:
                    if isinstance(request, OffsetCommitRequest):
                        task = asyncio.current_task()
                        assert task is not None
                        inflight.append(task)
                        request_ready.set()
                        await release.wait()
                    response: object = await send_request(request)
                    return response

                async def consume_until_revoked() -> None:
                    with pytest.raises(OwnershipLost):
                        await old.consume_one()

                with pytest.MonkeyPatch.context() as patch:
                    patch.setattr(coordinator, "_send_req", hold_commit)
                    patch.setattr(consumer_module, "OFFSET_COMMIT_TIMEOUT", 20.0)
                    try:
                        async with asyncio.TaskGroup() as tasks:
                            consuming = tasks.create_task(consume_until_revoked())
                            await request_ready.wait()
                            assert await counts(engine) == (1, 1, 1)
                            async with connected(
                                case, service.process, client_id="a-replacement"
                            ) as new:
                                assert partition in new.assignment.partitions
                                await consuming
                                assert len(inflight) == 1 and not inflight[0].done()
                                release.set()
                                (rejected,) = await asyncio.gather(
                                    *inflight, return_exceptions=True
                                )
                                assert isinstance(
                                    rejected,
                                    (
                                        IllegalGenerationError,
                                        RebalanceInProgressError,
                                        UnknownMemberIdError,
                                    ),
                                )
                                assert len(inflight) == 1
                                assert await confirmed(new.consumer, partition) is None
                    finally:
                        release.set()
                        await asyncio.gather(*inflight, return_exceptions=True)
            async with connected(case, service.process) as replay:
                await replay.consume_one()
                assert await confirmed(replay.consumer, partition) == record.offset + 1
                assert await counts(engine) == (1, 1, 1)

    asyncio.run(check(), loop_factory=asyncio.SelectorEventLoop)


@pytest.mark.parametrize("partition_count", [2])
def test_invalid_record_blocks_only_its_partition(case: Case) -> None:
    async def check() -> None:
        async with asyncio.timeout(30), database(case) as (engine, sessions):
            service = service_for(sessions)
            blocked, later, other = new_order(), new_order(), new_order()
            first_partition = TopicPartition(case.topic, 0)
            second_partition = TopicPartition(case.topic, 1)
            async with producer(case) as sender:
                await sender.send_and_wait(
                    case.topic, encode_event(blocked), key=b"wrong-key", partition=0
                )
                await send_order(sender, case, later)
                second = await send_order(sender, case, other, partition=1)
            async with connected(case, service.process) as adapter:
                await adapter.consume_one()
                await adapter.consume_one()
                assert paused(adapter.consumer) == {first_partition}
                assert not adapter.assignment.readiness.ready
                assert not await adapter.consumer.getmany(timeout_ms=200)
                assert await confirmed(adapter.consumer, first_partition) is None
                assert (
                    await confirmed(adapter.consumer, second_partition)
                    == second.offset + 1
                )
            async with connected(case, service.process) as adapter:
                await adapter.consume_one()
                assert paused(adapter.consumer) == {first_partition}
                assert await confirmed(adapter.consumer, first_partition) is None
            assert await counts(engine) == (1, 1, 1)
            async with engine.connect() as observer:
                assert (
                    await observer.execute(select(payments.c.order_id))
                ).scalar_one() == other.order_id

    asyncio.run(check(), loop_factory=asyncio.SelectorEventLoop)


def test_cancellation_before_db_commit_rolls_back_and_replays(case: Case) -> None:
    async def check() -> None:
        async with asyncio.timeout(30), database(case) as (engine, sessions):
            order = new_order()
            partition = TopicPartition(case.topic, 0)
            async with producer(case) as sender:
                record = await send_order(sender, case, order)
            transactions = postgres_transactions(sessions, PAYMENT_GROUP)
            staged = asyncio.Event()

            @asynccontextmanager
            async def pause_before_commit() -> AsyncIterator[PaymentTransaction]:
                async with transactions() as transaction:
                    yield transaction
                    staged.set()
                    await asyncio.Event().wait()

            cancelled = PaymentService(pause_before_commit)
            async with connected(case, cancelled.process) as adapter:
                async with asyncio.TaskGroup() as tasks:
                    task = tasks.create_task(adapter.consume_one())
                    await staged.wait()
                    assert await counts(engine) == (0, 0, 0)
                    task.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await task
                assert await confirmed(adapter.consumer, partition) is None
                assert await counts(engine) == (0, 0, 0)
            async with connected(case, service_for(sessions).process) as adapter:
                await adapter.consume_one()
                assert await confirmed(adapter.consumer, partition) == record.offset + 1
                assert await counts(engine) == (1, 1, 1)

    asyncio.run(check(), loop_factory=asyncio.SelectorEventLoop)
