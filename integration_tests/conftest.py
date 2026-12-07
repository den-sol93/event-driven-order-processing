"""Run each integration session against its own Compose project."""

import socket
import subprocess
from collections.abc import Iterator
from pathlib import Path
from uuid import uuid4

import pytest
from testcontainers.compose import DockerCompose

ROOT = Path(__file__).resolve().parents[1]


def run_compose(stand: DockerCompose, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [*stand.docker_compose_command(), *args],
        cwd=stand.context,
        check=True,
        text=True,
        capture_output=True,
        timeout=120,
    )


@pytest.fixture(scope="session")
def stand(tmp_path_factory: pytest.TempPathFactory) -> Iterator[DockerCompose]:
    env_file = tmp_path_factory.mktemp("compose") / "empty.env"
    env_file.touch()
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        kafka_port = listener.getsockname()[1]

    with pytest.MonkeyPatch.context() as env:
        env.setenv("COMPOSE_PROJECT_NAME", f"order-test-{uuid4().hex}")
        env.setenv("COMPOSE_PROFILES", "")
        env.setenv("ORDERS_DB_PORT", "0")
        env.setenv("PAYMENTS_DB_PORT", "0")
        env.setenv("KAFKA_PORT", str(kafka_port))
        with DockerCompose(
            ROOT, compose_file_name="compose.yaml", env_file=str(env_file)
        ) as stack:
            run_compose(stack, "run", "--rm", "-T", "kafka-init")
            yield stack
