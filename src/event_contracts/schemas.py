"""Version 1 event envelopes and payloads."""

from datetime import datetime, timedelta
from typing import Annotated, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator
from pydantic.types import AwareDatetime


class ContractModel(BaseModel):
    """Base model with strict configuration."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)


class EventEnvelope(ContractModel):
    """Base event envelope with metadata."""

    event_id: UUID
    order_id: UUID
    correlation_id: UUID
    schema_version: Annotated[int, Field(ge=1, le=1)]
    occurred_at: AwareDatetime

    @field_validator("occurred_at")
    @classmethod
    def validate_utc_datetime(cls, value: datetime) -> datetime:
        """Ensure datetime is in UTC timezone."""
        if value.utcoffset() != timedelta(0):
            raise ValueError("occurred_at must be in UTC timezone")
        return value


class OrderCreatedPayload(ContractModel):
    """Order created payload."""

    amount_minor: Annotated[int, Field(gt=0, le=9_223_372_036_854_775_807)]
    currency: Literal["RUB", "USD", "EUR"]


class PaymentCompletedPayload(ContractModel):
    """Payment completed payload."""

    payment_id: UUID


class PaymentFailedPayload(PaymentCompletedPayload):
    """Payment failed payload."""

    reason_code: Annotated[str, Field(pattern=r"^[a-z][a-z0-9_]{0,63}$")]


class OrderCreated(EventEnvelope):
    """Order created event."""

    event_type: Literal["order.created"]
    payload: OrderCreatedPayload


class PaymentCompleted(EventEnvelope):
    """Payment completed event."""

    event_type: Literal["payment.completed"]
    payload: PaymentCompletedPayload


class PaymentFailed(EventEnvelope):
    """Payment failed event."""

    event_type: Literal["payment.failed"]
    payload: PaymentFailedPayload


Event = Annotated[
    OrderCreated | PaymentCompleted | PaymentFailed, Field(discriminator="event_type")
]
