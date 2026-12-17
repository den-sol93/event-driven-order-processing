"""Запуск каждого сеанса интеграционных тестов в отдельном проекте Compose."""

import socket
import subprocess
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import URL, create_engine
from sqlalchemy.pool import NullPool
from sqlalchemy.schema import CreateSchema, DropSchema
from testcontainers.compose import DockerCompose

from service_runtime.secrets import SECRET_FILES, initialize_secrets, read_secret

ROOT = Path(__file__).resolve().parents[1]


def run_compose(
    stand: DockerCompose, *args: str, timeout: float = 120
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [*stand.docker_compose_command(), *args],
        cwd=stand.context,
        check=True,
        text=True,
        capture_output=True,
        timeout=timeout,
    )


@contextmanager
def compose_secret_files() -> Iterator[Path]:
    with (
        TemporaryDirectory(prefix="order-test-secrets-") as directory,
        pytest.MonkeyPatch.context() as env,
    ):
        root = Path(directory)
        settings = initialize_secrets(root / ".secrets")
        lines = []
        for name, path in settings.items():
            env.delenv(name, raising=False)
            source = Path(path).as_posix().replace("'", "\\'")
            lines.append(f"{name}='{source}'\n")
        env_file = root / ".env"
        env_file.write_text("".join(lines), encoding="utf-8", newline="\n")
        yield env_file


def stand_secret(stand: DockerCompose, role: str, purpose: str = "db") -> Path:
    assert stand.env_file is not None
    return (
        Path(stand.env_file[0]).parent
        / ".secrets"
        / SECRET_FILES[f"{role.upper()}_{purpose.upper()}_SECRET_FILE"]
    )


def stand_database_endpoint(stand: DockerCompose, role: str) -> URL:
    port = stand.get_service_port(f"{role}-db", 5432)
    assert port is not None
    return URL.create(
        "postgresql+psycopg",
        username=role,
        host="127.0.0.1",
        port=port,
        database=role,
    )


def stand_database_url(stand: DockerCompose, role: str) -> URL:
    return stand_database_endpoint(stand, role).set(
        password=read_secret(stand_secret(stand, role))
    )


@contextmanager
def migrated_database(stand: DockerCompose, role: str) -> Iterator[tuple[URL, Config]]:
    endpoint = stand_database_endpoint(stand, role)
    password_file = stand_secret(stand, role)
    url = endpoint.set(password=read_secret(password_file))
    config = Config(str(ROOT / "migrations" / role.removesuffix("s") / "alembic.ini"))
    schema = f"test_{uuid4().hex}"
    schema_settings = {"options": f"-csearch_path={schema}"}
    admin = create_engine(url, poolclass=NullPool, connect_args={"connect_timeout": 5})
    try:
        with admin.begin() as connection:
            connection.execute(CreateSchema(schema))
        try:
            with pytest.MonkeyPatch.context() as env:
                env.setenv(
                    f"{role.upper()}_DATABASE_URL",
                    str(endpoint.update_query_dict(schema_settings)),
                )
                env.setenv(f"{role.upper()}_DATABASE_PASSWORD_FILE", str(password_file))
                command.upgrade(config, "head")
                yield url.update_query_dict(schema_settings), config
        finally:
            with admin.begin() as connection:
                connection.execute(DropSchema(schema, cascade=True))
    finally:
        admin.dispose()


@pytest.fixture(scope="session")
def stand() -> Iterator[DockerCompose]:
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        kafka_port = listener.getsockname()[1]

    with compose_secret_files() as env_file, pytest.MonkeyPatch.context() as env:
        env.setenv("COMPOSE_PROJECT_NAME", f"order-test-{uuid4().hex}")
        env.setenv("COMPOSE_PROFILES", "")
        env.setenv("ORDERS_DB_PORT", "0")
        env.setenv("PAYMENTS_DB_PORT", "0")
        env.setenv("KAFKA_PORT", str(kafka_port))
        with DockerCompose(
            ROOT,
            compose_file_name="compose.yaml",
            env_file=str(env_file),
            services=["orders-db", "payments-db", "kafka"],
        ) as stack:
            run_compose(stack, "run", "--rm", "-T", "kafka-init")
            yield stack


@pytest.fixture(scope="module")
def orders_only() -> Iterator[DockerCompose]:
    with compose_secret_files() as env_file, pytest.MonkeyPatch.context() as env:
        env.setenv("COMPOSE_PROJECT_NAME", f"order-api-test-{uuid4().hex}")
        env.setenv("COMPOSE_PROFILES", "")
        env.setenv("ORDERS_DB_PORT", "0")
        with DockerCompose(
            ROOT,
            compose_file_name="compose.yaml",
            env_file=str(env_file),
            services=["orders-db"],
        ) as stack:
            running = run_compose(stack, "ps", "--services", "--status", "running")
            assert running.stdout.splitlines() == ["orders-db"]
            yield stack


@pytest.fixture
def orders_database(orders_only: DockerCompose) -> Iterator[URL]:
    with migrated_database(orders_only, "orders") as (url, _):
        yield url
