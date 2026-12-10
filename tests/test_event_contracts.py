"""Проверки сериализации, десериализации и ошибок валидации формата v1 для Kafka."""

import json

import pytest
from pydantic import ValidationError

from event_contracts.codec import decode_event, encode_event, event_key, event_topic
from event_contracts.schemas import Event, OrderCreated, PaymentCompleted, PaymentFailed

ORDER_ID = "9ad6d99b-8371-4ad0-8d94-8bbe5a350ef1"
PAYMENT_ID = "1edc80a7-6c8c-46ea-afc5-458fad324e8d"
ORDER_PAYLOAD = {"amount_minor": 129900, "currency": "RUB"}


def event_document(event_type: str, payload: dict[str, object]) -> dict[str, object]:
    return {
        "event_id": "60413702-f8c4-4a81-83e4-d7ce66286fd4",
        "event_type": event_type,
        "schema_version": 1,
        "occurred_at": "2026-12-07T12:00:00Z",
        "order_id": ORDER_ID,
        "correlation_id": "d3752e73-e78a-4bdb-ae1d-08c274f2fdf6",
        "payload": payload,
    }


@pytest.mark.parametrize(
    ("event_type", "payload", "model", "topic"),
    [
        ("order.created", ORDER_PAYLOAD, OrderCreated, "orders.events.v1"),
        (
            "payment.completed",
            {"payment_id": PAYMENT_ID},
            PaymentCompleted,
            "payments.events.v1",
        ),
        (
            "payment.failed",
            {"payment_id": PAYMENT_ID, "reason_code": "payment_declined"},
            PaymentFailed,
            "payments.events.v1",
        ),
    ],
)
def test_event_round_trip(
    event_type: str, payload: dict[str, object], model: type[Event], topic: str
) -> None:
    document = event_document(event_type, payload)
    event = decode_event(json.dumps(document).encode())
    assert type(event) is model
    assert event_key(event) == ORDER_ID.encode("ascii")
    assert event_topic(event) == topic
    encoded = encode_event(event)
    assert json.loads(encoded) == document
    assert decode_event(encoded) == event


@pytest.mark.parametrize(
    ("field", "value", "error_type"),
    [
        ("event_type", "order.cancelled", "union_tag_invalid"),
        ("schema_version", 2, "less_than_equal"),
        ("schema_version", True, "int_type"),
        ("schema_version", 1.0, "int_type"),
        ("schema_version", "1", "int_type"),
        ("order_id", "not-a-uuid", "uuid_parsing"),
        ("occurred_at", "2026-12-07T12:00:00", "timezone_aware"),
        ("occurred_at", "2026-12-07T12:00:00+03:00", "value_error"),
        ("occurred_at", 1_767_000_000, "datetime_type"),
        ("unexpected", "field", "extra_forbidden"),
    ],
)
def test_rejects_invalid_envelope(field: str, value: object, error_type: str) -> None:
    document = event_document("order.created", ORDER_PAYLOAD)
    document[field] = value
    with pytest.raises(ValidationError) as error:
        decode_event(json.dumps(document).encode())
    assert error.value.errors()[0]["type"] == error_type


@pytest.mark.parametrize(
    ("field", "error_type"),
    [("event_type", "union_tag_not_found"), ("schema_version", "missing")],
)
def test_requires_envelope_fields(field: str, error_type: str) -> None:
    document = event_document("order.created", ORDER_PAYLOAD)
    del document[field]
    with pytest.raises(ValidationError) as error:
        decode_event(json.dumps(document).encode())
    assert error.value.errors()[0]["type"] == error_type


@pytest.mark.parametrize(
    ("event_type", "payload", "field", "error_type"),
    [
        (
            "order.created",
            ORDER_PAYLOAD | {"amount_minor": 0},
            "amount_minor",
            "greater_than",
        ),
        (
            "order.created",
            ORDER_PAYLOAD | {"amount_minor": 9_223_372_036_854_775_808},
            "amount_minor",
            "less_than_equal",
        ),
        (
            "order.created",
            ORDER_PAYLOAD | {"amount_minor": "12"},
            "amount_minor",
            "int_type",
        ),
        (
            "order.created",
            ORDER_PAYLOAD | {"amount_minor": True},
            "amount_minor",
            "int_type",
        ),
        (
            "order.created",
            ORDER_PAYLOAD | {"currency": "JPY"},
            "currency",
            "literal_error",
        ),
        (
            "payment.completed",
            {"payment_id": PAYMENT_ID, "reason_code": "payment_declined"},
            "reason_code",
            "extra_forbidden",
        ),
        ("payment.failed", {"payment_id": PAYMENT_ID}, "reason_code", "missing"),
        (
            "payment.failed",
            {"payment_id": PAYMENT_ID, "reason_code": "Card declined"},
            "reason_code",
            "string_pattern_mismatch",
        ),
    ],
)
def test_rejects_invalid_payload(
    event_type: str, payload: dict[str, object], field: str, error_type: str
) -> None:
    with pytest.raises(ValidationError) as error:
        decode_event(json.dumps(event_document(event_type, payload)).encode())
    failure = error.value.errors()[0]
    assert failure["loc"] == (event_type, "payload", field)
    assert failure["type"] == error_type


def test_rejects_invalid_json() -> None:
    with pytest.raises(ValidationError) as error:
        decode_event(b"{")
    assert error.value.errors()[0]["type"] == "json_invalid"
