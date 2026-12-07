"""Kafka routing and JSON encoding for versioned events."""

from pydantic import TypeAdapter

from event_contracts.schemas import Event, OrderCreated

ORDERS_TOPIC = "orders.events.v1"
PAYMENTS_TOPIC = "payments.events.v1"

_event_adapter: TypeAdapter[Event] = TypeAdapter(Event)


def decode_event(data: bytes) -> Event:
    """Decode Kafka event bytes into typed Event."""
    return _event_adapter.validate_json(data)


def encode_event(event: Event) -> bytes:
    """Encode typed Event into Kafka JSON bytes."""
    return _event_adapter.dump_json(event)


def event_key(event: Event) -> bytes:
    """Encode event key as ASCII bytes from order_id."""
    return str(event.order_id).encode("ascii")


def event_topic(event: Event) -> str:
    """Return Kafka topic for event type."""
    if isinstance(event, OrderCreated):
        return ORDERS_TOPIC
    return PAYMENTS_TOPIC
