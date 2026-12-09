"""Запуск Uvicorn с проверкой живости сервиса и структурированными логами."""

import asyncio
import json
import logging
import traceback
from datetime import UTC, datetime
from types import FrameType
from typing import cast

from fastapi import FastAPI
from uvicorn import Config, Server

from service_runtime.lifecycle import Lifecycle

HTTP_DRAIN_SECONDS = 5


class JsonLogFormatter(logging.Formatter):
    def __init__(self, service: str) -> None:
        super().__init__()
        self._service = service

    def format(self, record: logging.LogRecord) -> str:
        fields = vars(record)
        result: dict[str, object] = {
            "time": datetime.fromtimestamp(record.created, UTC).isoformat(),
            "level": record.levelname,
            "service": self._service,
            "action": record.getMessage(),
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
    handler = logging.StreamHandler()
    handler.setFormatter(JsonLogFormatter(service))
    logging.basicConfig(handlers=[handler], level=logging.INFO, force=True)


async def health() -> dict[str, str]:
    return {"status": "ok"}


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
