"""Конверты и полезная нагрузка событий версии v1."""

from datetime import datetime, timedelta
from typing import Annotated, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator
from pydantic.types import AwareDatetime


class ContractModel(BaseModel):
    """Базовая модель со строгой конфигурацией."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)


class EventEnvelope(ContractModel):
    """Базовый конверт события с метаданными."""

    event_id: UUID
    order_id: UUID
    correlation_id: UUID
    schema_version: Annotated[int, Field(ge=1, le=1)]
    occurred_at: AwareDatetime

    @field_validator("occurred_at")
    @classmethod
    def validate_utc_datetime(cls, value: datetime) -> datetime:
        """Проверка времени в часовом поясе UTC."""
        if value.utcoffset() != timedelta(0):
            raise ValueError("occurred_at must be in UTC timezone")
        return value


class OrderCreatedPayload(ContractModel):
    """Полезная нагрузка события order.created."""

    amount_minor: Annotated[int, Field(gt=0, le=9_223_372_036_854_775_807)]
    currency: Literal["RUB", "USD", "EUR"]


class PaymentCompletedPayload(ContractModel):
    """Полезная нагрузка события payment.completed."""

    payment_id: UUID


class PaymentFailedPayload(PaymentCompletedPayload):
    """Полезная нагрузка события payment.failed."""

    reason_code: Annotated[str, Field(pattern=r"^[a-z][a-z0-9_]{0,63}$")]


class OrderCreated(EventEnvelope):
    """Событие order.created."""

    event_type: Literal["order.created"]
    payload: OrderCreatedPayload


class PaymentCompleted(EventEnvelope):
    """Событие payment.completed."""

    event_type: Literal["payment.completed"]
    payload: PaymentCompletedPayload


class PaymentFailed(EventEnvelope):
    """Событие payment.failed."""

    event_type: Literal["payment.failed"]
    payload: PaymentFailedPayload


Event = Annotated[
    OrderCreated | PaymentCompleted | PaymentFailed, Field(discriminator="event_type")
]
