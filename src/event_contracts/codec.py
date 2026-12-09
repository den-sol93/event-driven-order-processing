"""Маршрутизация Kafka и кодирование версионированных событий в JSON."""

from pydantic import TypeAdapter

from event_contracts.schemas import Event, OrderCreated

ORDERS_TOPIC = "orders.events.v1"
PAYMENTS_TOPIC = "payments.events.v1"

_event_adapter: TypeAdapter[Event] = TypeAdapter(Event)


def decode_event(data: bytes) -> Event:
    """Преобразование байтов события Kafka в типизированный Event."""
    return _event_adapter.validate_json(data)


def encode_event(event: Event) -> bytes:
    """Кодирование типизированного Event в байты JSON для Kafka."""
    return _event_adapter.dump_json(event)


def event_key(event: Event) -> bytes:
    """Кодирование ключа события из order_id в байты ASCII."""
    return str(event.order_id).encode("ascii")


def event_topic(event: Event) -> str:
    """Выбор топика Kafka по типу события."""
    if isinstance(event, OrderCreated):
        return ORDERS_TOPIC
    return PAYMENTS_TOPIC
