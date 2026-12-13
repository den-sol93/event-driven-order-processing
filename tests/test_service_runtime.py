"""Проверки общего журнала сервисов и жизненного цикла сервера."""

import asyncio
import json
import logging
import signal
import sys
from datetime import datetime
from unittest.mock import AsyncMock, MagicMock

import pytest
from fastapi import FastAPI
from uvicorn import Config, Server

from service_runtime import http, lifecycle


@pytest.mark.parametrize(
    ("level", "expected"),
    [
        (None, logging.INFO),
        (" DEBUG ", logging.DEBUG),
        ("INFO", logging.INFO),
        ("warning", logging.WARNING),
        ("ERROR", logging.ERROR),
        ("CRITICAL", logging.CRITICAL),
    ],
)
def test_logging_configuration(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    level: str | None,
    expected: int,
) -> None:
    if level is None:
        monkeypatch.delenv("LOG_LEVEL", raising=False)
    else:
        monkeypatch.setenv("LOG_LEVEL", level)
    for name in http.APPLICATION_LOGGERS:
        caplog.set_level(logging.getLogger(name).level, logger=name)
    basic_config = MagicMock()
    monkeypatch.setattr(logging, "basicConfig", basic_config)
    http.configure_logging("order-service")
    settings = basic_config.call_args.kwargs
    assert settings["level"] == logging.INFO and settings["force"]
    caplog.set_level(settings["level"])
    caplog.handler.setLevel(logging.DEBUG)
    for name in http.APPLICATION_LOGGERS:
        logger = logging.getLogger(f"{name}.module")
        assert logger.getEffectiveLevel() == expected
        logger.debug("Application diagnostics")
    logging.getLogger("aiokafka").debug("Dependency diagnostics")
    assert caplog.messages == (
        ["Application diagnostics"] * len(http.APPLICATION_LOGGERS)
        if expected == logging.DEBUG
        else []
    )
    (handler,) = settings["handlers"]
    record = logging.LogRecord(
        "order_service.application",
        logging.INFO,
        "",
        0,
        "Committed %s",
        ("order",),
        None,
    )
    bare = json.loads(handler.format(record))
    assert datetime.fromisoformat(bare.pop("time")).utcoffset() is not None
    assert bare == {
        "level": "INFO",
        "service": "order-service",
        "action": "Committed order",
        "order_id": None,
        "event_id": None,
        "correlation_id": None,
    }
    vars(record).update(
        order_id="order", event_id="event", correlation_id="trace", offset=9
    )
    enriched = json.loads(handler.format(record))
    assert (enriched["order_id"], enriched["event_id"], enriched["correlation_id"]) == (
        "order",
        "event",
        "trace",
    )
    assert enriched["offset"] == 9


@pytest.mark.parametrize("level", ["TRACE", "", "postgresql://orders:secret@localhost"])
def test_invalid_log_level(monkeypatch: pytest.MonkeyPatch, level: str) -> None:
    monkeypatch.setenv("LOG_LEVEL", level)
    with pytest.raises(ValueError, match="LOG_LEVEL должен быть одним из") as error:
        http.configure_logging("order-service")
    if level:
        assert level not in str(error.value)


@pytest.mark.parametrize("name", ["aiokafka", "uvicorn.error"])
def test_dependency_log_omits_raw_text(name: str) -> None:
    record = logging.LogRecord(
        name, logging.ERROR, "", 0, "postgresql://orders:secret@localhost", (), None
    )
    vars(record).update(reason="private token")
    result = http.JsonLogFormatter("order-service").format(record)
    assert "secret" not in result and "private token" not in result
    assert json.loads(result)["action"] == name


def test_uvicorn_shutdown_action_is_preserved() -> None:
    record = logging.LogRecord(
        "uvicorn.error", logging.INFO, "", 0, "Application shutdown complete.", (), None
    )
    result = http.JsonLogFormatter("order-service").format(record)
    assert json.loads(result)["action"] == "Application shutdown complete."


def test_exception_log_contains_trace_and_identifiers_without_exception_text() -> None:
    record = logging.LogRecord(
        "order_service.application", logging.ERROR, "", 0, "Failed", (), None
    )
    vars(record).update(order_id="order", event_id="event", correlation_id="trace")
    try:
        raise ValueError("private payload")
    except ValueError:
        record.exc_info = sys.exc_info()
    result = http.JsonLogFormatter("order-service").format(record)
    fields = json.loads(result)
    assert len(result.splitlines()) == 1
    assert "private payload" not in result
    assert fields["exception"]["type"] == "ValueError"
    assert fields["exception"]["traceback"][0].endswith(
        "in test_exception_log_contains_trace_and_identifiers_without_exception_text"
    )
    assert (fields["order_id"], fields["event_id"], fields["correlation_id"]) == (
        "order",
        "event",
        "trace",
    )


@pytest.mark.asyncio
async def test_server_withdraws_readiness_on_signal_and_exits_on_worker_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    normal_tick = AsyncMock(return_value=False)
    monkeypatch.setattr(Server, "on_tick", normal_tick)
    state = lifecycle.Lifecycle()
    state.started = True
    server = http.ServiceServer(Config(FastAPI(), log_config=None), state)
    assert not await server.on_tick(1)
    assert state.ready
    server.handle_exit(signal.SIGTERM, None)
    assert server.should_exit and not state.ready
    state.failed = True
    assert await server.on_tick(2)
    normal_tick.assert_awaited_once_with(1)


@pytest.mark.parametrize("failed", [False, True])
def test_console_configures_uvicorn(
    failed: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    app = FastAPI()
    state = lifecycle.Lifecycle()
    app.state.lifecycle = state
    server = MagicMock()
    logging_setup = MagicMock()

    async def run() -> None:
        assert isinstance(asyncio.get_running_loop(), asyncio.SelectorEventLoop)
        state.failed = failed

    server.return_value.serve = AsyncMock(side_effect=run)
    monkeypatch.setattr(http, "ServiceServer", server)
    monkeypatch.setattr(http, "configure_logging", logging_setup)
    if failed:
        with pytest.raises(SystemExit) as exc:
            http.serve(app, "order-service", "0.0.0.0", 8000)
        assert exc.value.code == 1
    else:
        http.serve(app, "order-service", "0.0.0.0", 8000)
    config, lifecycle_arg = server.call_args.args
    assert config.app is app and lifecycle_arg is state
    assert config.host == "0.0.0.0" and config.port == 8000
    assert config.lifespan == "on"
    assert config.timeout_graceful_shutdown == http.HTTP_DRAIN_SECONDS
    assert not config.access_log
    logging_setup.assert_called_once_with("order-service")
    server.return_value.serve.assert_awaited_once_with()


@pytest.mark.asyncio
async def test_shutdown_cancels_worker_after_drain_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(lifecycle, "WORK_DRAIN_SECONDS", 0.01)
    state = lifecycle.Lifecycle()
    working = asyncio.Event()
    cancelled = asyncio.Event()

    async def worker() -> None:
        working.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            assert state.stopping.is_set() and not state.ready
            cancelled.set()
            raise

    async with asyncio.timeout(2):
        async with state.running(AsyncMock(), [worker]):
            await working.wait()
            assert state.ready
        assert cancelled.is_set()
