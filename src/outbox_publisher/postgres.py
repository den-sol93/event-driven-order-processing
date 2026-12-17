"""Общее хранилище PostgreSQL для издателей outbox обоих сервисов."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import timedelta
from uuid import uuid4

from sqlalchemy import Table, Update, func, or_, select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from event_contracts.codec import decode_event
from outbox_publisher.application import OutboxDatabaseUnavailable, OutboxMessage
from service_runtime.database import is_database_unavailable


class PostgresOutbox:
    def __init__(
        self, sessions: async_sessionmaker[AsyncSession], table: Table
    ) -> None:
        self._sessions = sessions
        self._table = table

    @asynccontextmanager
    async def _transaction(self) -> AsyncIterator[AsyncSession]:
        try:
            async with self._sessions.begin() as session:
                yield session
        except SQLAlchemyError as error:
            if not is_database_unavailable(error):
                raise
            raise OutboxDatabaseUnavailable from error

    async def claim(self, lease_seconds: float) -> OutboxMessage | None:
        table = self._table
        now = func.statement_timestamp()
        candidate = (
            select(table.c.event_id)
            .where(
                table.c.published_at.is_(None),
                table.c.next_attempt_at <= now,
                or_(
                    table.c.lease_expires_at.is_(None), table.c.lease_expires_at <= now
                ),
            )
            .order_by(table.c.next_attempt_at, table.c.event_id)
            .limit(1)
            .with_for_update(skip_locked=True)
            .correlate(None)
            .scalar_subquery()
        )
        statement = (
            table.update()
            .where(table.c.event_id == candidate)
            .values(
                lease_token=uuid4(),
                lease_expires_at=now + timedelta(seconds=lease_seconds),
            )
            .returning(
                table.c.event_id,
                table.c.order_id,
                table.c.lease_token,
                table.c.topic,
                table.c.payload,
                table.c.attempts,
            )
        )
        async with self._transaction() as session:
            result = await session.execute(statement)
            row = result.mappings().one_or_none()
        if row is None:
            return None
        return OutboxMessage(
            event_id=row["event_id"],
            order_id=row["order_id"],
            correlation_id=decode_event(row["payload"]).correlation_id,
            lease_token=row["lease_token"],
            topic=row["topic"],
            payload=row["payload"],
            attempts=row["attempts"],
        )

    async def mark_published(self, message: OutboxMessage) -> bool:
        return await self._finish(
            message,
            self._table.update().values(published_at=func.statement_timestamp()),
        )

    async def reschedule(self, message: OutboxMessage, delay_seconds: int) -> bool:
        return await self._finish(
            message,
            self._table.update().values(
                attempts=self._table.c.attempts + 1,
                next_attempt_at=func.statement_timestamp()
                + timedelta(seconds=delay_seconds),
            ),
        )

    async def _finish(self, message: OutboxMessage, statement: Update) -> bool:
        table = self._table
        statement = (
            statement.where(
                table.c.event_id == message.event_id,
                table.c.lease_token == message.lease_token,
                table.c.lease_expires_at > func.statement_timestamp(),
            )
            .values(lease_token=None, lease_expires_at=None)
            .returning(table.c.event_id)
        )
        async with self._transaction() as session:
            result = await session.execute(statement)
            return result.scalar_one_or_none() is not None
