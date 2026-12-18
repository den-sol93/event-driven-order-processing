"""Регрессии автономного запуска и безопасного вывода демонстрации."""

import importlib
import json
import subprocess
from pathlib import Path
from unittest.mock import Mock, call

import pytest

demo = importlib.import_module("scripts.demo")
ORDER = demo.Order("order-one", "correlation-one", 0, 0)
LOG = {
    "service": "order-service",
    "time": "2026-12-18T12:00:00+00:00",
    "level": "DEBUG",
    "action": "Kafka offset committed",
    "order_id": ORDER.id,
    "correlation_id": ORDER.correlation_id,
    "partition": 0,
    "offset": 4,
    "committed_offset": 5,
}


def test_show_logs_filters_by_both_ids_and_displays_only_safe_fields(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    program = demo.Demo(interactive=True)
    records = [
        {**LOG, "time": {"invalid": "synthetic-private-time"}},
        {**LOG, "action": ["synthetic-private-action"]},
        {**LOG, "service": ["synthetic-private-service"]},
        {**LOG, "level": {"unexpected": True}},
        {**LOG, "order_id": "another-order"},
        {**LOG, "correlation_id": "another-correlation"},
        {**LOG, "level": "INFO"},
        {
            **LOG,
            "time": "2026-12-18T11:00:00+00:00",
            "level": "WARNING",
            "action": "Outbox retry scheduled",
            "event_id": ["synthetic-private-event"],
            "partition": False,
            "attempt": 1,
        },
        {**LOG, "exception": {"message": "synthetic-private-exception"}},
    ]
    text = "\nsynthetic-private startup\n{bad json\n[]\n42\nnull\n{}\n"
    text += "\n".join(map(json.dumps, records))
    monkeypatch.setattr(program, "compose", Mock(return_value=text))

    program.show_logs(ORDER)

    output = capsys.readouterr().out
    assert "synthetic-private" not in output
    assert "another-" not in output
    retry, committed = map(json.loads, output.splitlines()[1:])
    assert committed == LOG
    assert retry["action"] == "Outbox retry scheduled"
    assert retry["attempt"] == 1
    assert "event_id" not in retry
    assert "partition" not in retry


def test_show_logs_fails_explicitly_without_evidence(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    program = demo.Demo(interactive=True)
    monkeypatch.setattr(
        program, "compose", Mock(return_value="\nprivate startup details\n{}\n")
    )
    with pytest.raises(RuntimeError, match="нет диагностических записей"):
        program.show_logs(ORDER)
    assert not capsys.readouterr().out


def test_offline_requires_image() -> None:
    with pytest.raises(demo.OfflinePreparationError, match="--offline требует --image"):
        demo.Demo(offline=True)


@pytest.mark.parametrize("engine_status", [0, 1])
def test_offline_preflight_protects_compose_from_missing_engine_or_images(
    engine_status: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    program = demo.Demo(image="app:local", offline=True)
    config = json.dumps(
        {
            "services": {
                "api": {"image": "app:local"},
                "migration": {"image": "app:local"},
                "db": {"image": "postgres:from-compose"},
                "broker": {"image": "broker:from-compose"},
            }
        }
    )
    compose = Mock(side_effect=["2.39.4", config])
    docker = Mock(
        side_effect=[
            subprocess.CompletedProcess("info", engine_status),
            subprocess.CompletedProcess("inspect", 0),
            subprocess.CompletedProcess("inspect", 1, stderr="private error"),
            subprocess.CompletedProcess("inspect", 0),
        ]
    )
    monkeypatch.setattr(program, "compose", compose)
    monkeypatch.setattr(program, "docker", docker)
    temporary_paths: list[Path] = []

    def secrets(path: Path) -> dict[str, str]:
        temporary_paths.append(path)
        return {}

    monkeypatch.setattr(demo, "initialize_secrets", secrets)

    with pytest.raises(demo.OfflinePreparationError) as failure:
        program.run()

    assert all(not path.exists() for path in temporary_paths)
    if engine_status:
        assert "Docker Engine недоступен" in str(failure.value)
        compose.assert_not_called()
    else:
        assert "broker:from-compose" in str(failure.value)
        assert "pull --ignore-buildable" in str(failure.value)
        assert "private error" not in str(failure.value)
        assert compose.call_args_list == [
            call("version", "--short"),
            call("config", "--format", "json"),
        ]
        assert docker.call_args_list[1:] == [
            call("image", "inspect", "--", ref)
            for ref in ("app:local", "broker:from-compose", "postgres:from-compose")
        ]


def test_offline_refuses_compose_service_with_build(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    program = demo.Demo(image="app:local", offline=True)
    docker = Mock(return_value=subprocess.CompletedProcess("info", 0))
    monkeypatch.setattr(program, "docker", docker)
    monkeypatch.setattr(
        program,
        "compose",
        Mock(
            side_effect=[
                "2.39.4",
                '{"services":{"api":{"image":"app:local","build":"."}}}',
            ]
        ),
    )
    with pytest.raises(demo.OfflinePreparationError, match="Сервис api"):
        program.check_offline_environment()
    assert docker.call_count == 1


def test_offline_uses_local_images_for_startup_and_kafka_restart(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    program = demo.Demo(image="app:local", offline=True)
    config = (
        '{"services":{"api":{"image":"app:local"},"broker":{"image":"broker:local"}}}'
    )
    compose = Mock(
        side_effect=lambda *args, **kwargs: {
            "version": "2.39.4",
            "config": config,
            "port": "127.0.0.1:8000",
            "ps": "container-id",
        }.get(args[0], "")
    )
    monkeypatch.setattr(program, "compose", compose)
    monkeypatch.setattr(
        program, "docker", Mock(return_value=subprocess.CompletedProcess("docker", 0))
    )
    terminal = {"status": "paid"}
    pending = {
        "status": "pending_payment",
        "published_at": None,
        "correlation_id": ORDER.correlation_id,
        "event_id": "event",
    }
    monkeypatch.setattr(program, "offsets", Mock(return_value={}))
    monkeypatch.setattr(program, "new_order", Mock(return_value=ORDER))
    monkeypatch.setattr(program, "wait_terminal", Mock(return_value=terminal))
    monkeypatch.setattr(program, "wait_delivery", Mock(return_value=(pending, {}, {})))
    monkeypatch.setattr(program, "outbox", Mock(return_value=pending))
    monkeypatch.setattr(demo, "request", Mock(return_value=(200, {"status": "ok"})))

    program.run()

    commands = [entry.args for entry in compose.call_args_list]
    assert [args[1:4] for args in commands if args[0] == "up"] == [
        ("--no-build", "--pull", "never"),
        ("--no-build", "--pull", "never"),
    ]
    assert "kafka" == [args for args in commands if args[0] == "up"][-1][-1]
    assert not any(args[0] in {"pull", "build"} for args in commands)
    assert commands[-1] == ("down", "--volumes")


def test_offline_pause_never_opens_swagger(monkeypatch: pytest.MonkeyPatch) -> None:
    browser = Mock()
    monkeypatch.setattr(demo.webbrowser, "open", browser)
    monkeypatch.setattr("builtins.input", Mock(return_value="s"))
    demo.Demo(interactive=True, image="app:local", offline=True).pause("API")
    browser.assert_not_called()


@pytest.mark.parametrize(
    "error", [KeyboardInterrupt(), subprocess.TimeoutExpired("docker compose up", 60)]
)
def test_cleanup_retries_after_interrupted_compose(
    error: BaseException, monkeypatch: pytest.MonkeyPatch
) -> None:
    program = demo.Demo(image="app:local")
    compose = Mock(side_effect=[RuntimeError("container creation in progress"), ""])
    wait = Mock()
    monkeypatch.setattr(program, "compose", compose)
    monkeypatch.setattr(demo, "sleep", wait)

    with pytest.raises(type(error)) as interrupted, program.cleanup_stand():
        raise error

    assert interrupted.value is error
    wait.assert_called_once_with(demo.CLEANUP_RETRY_DELAY)
    assert compose.mock_calls == [call("down", "--volumes", timeout=90)] * 2
