"""Запуск Uvicorn с проверкой живости сервиса и структурированными логами."""

import asyncio
import json
import logging
import os
import traceback
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from types import FrameType
from typing import cast

from fastapi import FastAPI, HTTPException, status
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncEngine
from uvicorn import Config, Server

from service_runtime.database import check_database, is_database_unavailable
from service_runtime.lifecycle import Lifecycle

HTTP_DRAIN_SECONDS = 5
APPLICATION_LOGGERS = (
    "order_service",
    "payment_service",
    "outbox_publisher",
    "kafka_consumer",
    "service_runtime",
)
LOG_LEVELS = ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL")
UVICORN_ACTIONS = (
    "Waiting for application startup.",
    "Application startup complete.",
    "Application startup failed. Exiting.",
    "Shutting down",
    "Waiting for application shutdown.",
    "Application shutdown complete.",
    "Application shutdown failed. Exiting.",
)


class JsonLogFormatter(logging.Formatter):
    def __init__(self, service: str) -> None:
        super().__init__()
        self._service = service

    def format(self, record: logging.LogRecord) -> str:
        application = record.name.partition(".")[0] in APPLICATION_LOGGERS
        fields = vars(record) if application else {}
        action = record.name
        if application:
            action = record.getMessage()
        elif record.name == "uvicorn.error" and record.msg in UVICORN_ACTIONS:
            action = record.msg
        result: dict[str, object] = {
            "time": datetime.fromtimestamp(record.created, UTC).isoformat(),
            "level": record.levelname,
            "service": self._service,
            "action": action,
            "order_id": fields.get("order_id"),
            "event_id": fields.get("event_id"),
            "correlation_id": fields.get("correlation_id"),
        }
        exc_type, _, tb = record.exc_info or (None, None, None)
        if exc_type is not None:
            result["exception"] = {
                "type": exc_type.__name__,
                "traceback": [
                    f"{frame.f_code.co_filename}:{lineno} in {frame.f_code.co_name}"
                    for frame, lineno in traceback.walk_tb(tb)
                ],
            }
        result.update(
            {
                name: fields[name]
                for name in (
                    "reason",
                    "topic",
                    "partition",
                    "offset",
                    "committed_offset",
                    "attempt",
                    "duration_ms",
                    "current_status",
                    "received_status",
                    "result_event_id",
                    "delay_seconds",
                )
                if name in fields
            }
        )
        return json.dumps(result, ensure_ascii=False)


def configure_logging(service: str) -> None:
    level = os.getenv("LOG_LEVEL", "INFO").strip().upper()
    if level not in LOG_LEVELS:
        raise ValueError(f"LOG_LEVEL должен быть одним из: {', '.join(LOG_LEVELS)}")
    handler = logging.StreamHandler()
    handler.setFormatter(JsonLogFormatter(service))
    for name in APPLICATION_LOGGERS:
        logging.getLogger(name).setLevel(level)
    logging.basicConfig(handlers=[handler], level=logging.INFO, force=True)


async def health() -> dict[str, str]:
    return {"status": "ok"}


@contextmanager
def database_http_errors(detail: str) -> Iterator[None]:
    try:
        yield
    except SQLAlchemyError as error:
        if not is_database_unavailable(error):
            raise
        raise HTTPException(status.HTTP_503_SERVICE_UNAVAILABLE, detail) from None


async def require_database_ready(engine: AsyncEngine, detail: str) -> None:
    with database_http_errors(detail):
        try:
            await check_database(engine)
        except TimeoutError:
            raise HTTPException(status.HTTP_503_SERVICE_UNAVAILABLE, detail) from None


class ServiceServer(Server):
    def __init__(self, config: Config, lifecycle: Lifecycle) -> None:
        super().__init__(config)
        self._lifecycle = lifecycle

    def handle_exit(self, sig: int, frame: FrameType | None) -> None:
        self._lifecycle.stopping.set()
        super().handle_exit(sig, frame)

    async def on_tick(self, counter: int) -> bool:
        return self._lifecycle.failed or await super().on_tick(counter)


def serve(app: FastAPI, service: str, host: str, port: int) -> None:
    configure_logging(service)
    lifecycle = cast(Lifecycle, app.state.lifecycle)
    server = ServiceServer(
        Config(
            app,
            host=host,
            port=port,
            lifespan="on",
            log_config=None,
            access_log=False,
            timeout_graceful_shutdown=HTTP_DRAIN_SECONDS,
        ),
        lifecycle,
    )
    asyncio.run(server.serve(), loop_factory=asyncio.SelectorEventLoop)
    if lifecycle.failed:
        raise SystemExit(1)
