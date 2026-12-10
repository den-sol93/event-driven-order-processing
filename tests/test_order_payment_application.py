"""Проверки транзакции применения результата к заказу и ее адаптера Kafka."""

from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest
from aiokafka import TopicPartition
from sqlalchemy import Result
from sqlalchemy.ext.asyncio import AsyncSession

from event_contracts.codec import PAYMENTS_TOPIC, encode_event, event_key
from event_contracts.schemas import (
    Event,
    OrderCreated,
    OrderCreatedPayload,
    PaymentCompleted,
    PaymentCompletedPayload,
    PaymentFailed,
    PaymentFailedPayload,
)
from kafka_consumer import consumer as kafka
from order_service.application import OrderStatus
from order_service.consumer import ORDER_GROUP, OrderResultConsumer, run_result_consumer
from order_service.payment_results import (
    ApplyPaymentResult,
    PaymentResult,
    TerminalStatus,
    UnknownOrder,
)
from order_service.result_repository import postgres_result_transactions

PARTITION = TopicPartition(PAYMENTS_TOPIC, 2)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("current", "new_marker", "target"),
    [
        ("pending_payment", True, "paid"),
        ("pending_payment", True, "payment_failed"),
        ("paid", True, "paid"),
        ("paid", True, "payment_failed"),
        ("payment_failed", True, "paid"),
        ("paid", False, "payment_failed"),
        (None, True, "paid"),
    ],
)
async def test_apply_payment_result_transaction(
    current: OrderStatus | None,
    new_marker: bool,
    target: TerminalStatus,
    caplog: pytest.LogCaptureFixture,
) -> None:
    sessions = MagicMock()
    session = MagicMock(spec=AsyncSession)
    transaction = sessions.begin.return_value
    transaction.__aenter__.return_value = session
    result = MagicMock(spec=Result)
    event = PaymentResult(uuid4(), uuid4(), uuid4(), target)
    result.scalar_one_or_none.side_effect = [
        event.event_id if new_marker else None,
        current,
    ]
    session.execute.return_value = result
    service = ApplyPaymentResult(postgres_result_transactions(sessions, ORDER_GROUP))

    if current is None:
        with pytest.raises(UnknownOrder):
            await service.apply(event)
        assert transaction.__aexit__.await_args.args[0] is UnknownOrder
    else:
        await service.apply(event)
        transaction.__aexit__.assert_awaited_once_with(None, None, None)

    writes = [call.args[0] for call in session.execute.await_args_list]
    assert "ON CONFLICT (consumer_name, event_id) DO NOTHING" in str(writes[0])
    assert writes[0].compile().params["consumer_name"] == ORDER_GROUP
    assert writes[0].compile().params["event_id"] == event.event_id
    if not new_marker:
        assert len(writes) == 1
        assert not caplog.records
        return
    assert "FOR UPDATE" in str(writes[1])
    assert event.order_id in writes[1].compile().params.values()
    if current == "pending_payment":
        assert len(writes) == 3
        assert "orders.status =" in str(writes[2])
        assert set(writes[2].compile().params.values()) == {
            event.order_id,
            "pending_payment",
            target,
        }
    else:
        assert len(writes) == 2
    if current is not None and current not in ("pending_payment", target):
        (record,) = caplog.records
        assert record.message == "Conflicting payment result ignored"
        assert record.__dict__["event_id"] == str(event.event_id)
        assert record.__dict__["order_id"] == str(event.order_id)
        assert record.__dict__["correlation_id"] == str(event.correlation_id)
        assert record.__dict__["current_status"] == current
        assert record.__dict__["received_status"] == target
    else:
        assert not caplog.records


def new_event(event_type: str) -> Event:
    values = dict(
        event_id=uuid4(),
        order_id=uuid4(),
        correlation_id=uuid4(),
        schema_version=1,
        occurred_at=datetime.now(UTC),
        event_type=event_type,
    )
    if event_type == "payment.completed":
        return PaymentCompleted.model_validate(
            {
                **values,
                "payload": PaymentCompletedPayload(payment_id=uuid4()),
            }
        )
    if event_type == "payment.failed":
        return PaymentFailed.model_validate(
            {
                **values,
                "payload": PaymentFailedPayload(
                    payment_id=uuid4(), reason_code="declined"
                ),
            }
        )
    return OrderCreated.model_validate(
        {
            **values,
            "payload": OrderCreatedPayload(amount_minor=25, currency="USD"),
        }
    )


def broker_with(event: Event) -> MagicMock:
    broker = MagicMock()
    broker.getone = AsyncMock(
        return_value=SimpleNamespace(
            topic=PAYMENTS_TOPIC,
            partition=2,
            offset=8,
            key=event_key(event),
            value=encode_event(event),
        )
    )
    broker.commit = AsyncMock()
    return broker


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("event_type", "status"),
    [("payment.completed", "paid"), ("payment.failed", "payment_failed")],
)
async def test_result_worker_uses_order_group_and_confirms_after_application(
    event_type: str, status: TerminalStatus, monkeypatch: pytest.MonkeyPatch
) -> None:
    event = new_event(event_type)
    broker = broker_with(event)
    transport = MagicMock(return_value=broker)

    async def apply(result: PaymentResult) -> None:
        broker.commit.assert_not_awaited()
        assert result == PaymentResult(
            event.event_id, event.order_id, event.correlation_id, status
        )

    async def worker(factory: object, stopping: object) -> None:
        assert callable(factory)
        assert stopping is None
        adapter = factory()
        adapter.assignment.on_partitions_assigned({PARTITION})
        await adapter.consume_one()
        broker.subscribe.assert_called_once_with(
            [PAYMENTS_TOPIC], listener=adapter.assignment
        )

    monkeypatch.setattr(kafka, "create_consumer", transport)
    monkeypatch.setattr(kafka, "run_consumer", worker)
    await run_result_consumer("broker:9092", apply)
    transport.assert_called_once_with(
        "broker:9092", group_id=ORDER_GROUP, client_id=ORDER_GROUP
    )
    broker.commit.assert_awaited_once_with({PARTITION: 9})


@pytest.mark.asyncio
@pytest.mark.parametrize("unknown_order", [False, True])
async def test_order_consumer_blocks_unexpected_type_or_missing_order(
    unknown_order: bool, caplog: pytest.LogCaptureFixture
) -> None:
    event = new_event("payment.completed" if unknown_order else "order.created")
    broker = broker_with(event)
    apply = AsyncMock(side_effect=UnknownOrder)
    readiness = kafka.ConsumerReadiness()
    adapter = OrderResultConsumer(broker, apply, readiness)
    adapter.assignment.on_partitions_assigned({PARTITION})
    await adapter.consume_one()
    assert apply.await_count == int(unknown_order)
    assert not readiness.ready
    broker.pause.assert_called_once_with(PARTITION)
    broker.commit.assert_not_awaited()
    (entry,) = caplog.records
    assert entry.__dict__["event_id"] == str(event.event_id)
