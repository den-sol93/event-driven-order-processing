"""Запуск каждого сеанса интеграционных тестов в отдельном проекте Compose."""

import socket
import subprocess
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from uuid import uuid4

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import URL, create_engine
from sqlalchemy.pool import NullPool
from sqlalchemy.schema import CreateSchema, DropSchema
from testcontainers.compose import DockerCompose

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
def migrated_database(stand: DockerCompose, role: str) -> Iterator[tuple[URL, Config]]:
    port = stand.get_service_port(f"{role}-db", 5432)
    assert port is not None
    url = URL.create(
        "postgresql+psycopg",
        username=role,
        password=role,
        host="127.0.0.1",
        port=port,
        database=role,
    )
    config = Config(str(ROOT / "migrations" / role.removesuffix("s") / "alembic.ini"))
    schema = f"test_{uuid4().hex}"
    schema_url = url.update_query_dict({"options": f"-csearch_path={schema}"})
    admin = create_engine(url, poolclass=NullPool, connect_args={"connect_timeout": 5})
    try:
        with admin.begin() as connection:
            connection.execute(CreateSchema(schema))
        try:
            with pytest.MonkeyPatch.context() as env:
                env.setenv(
                    f"{role.upper()}_DATABASE_URL",
                    schema_url.render_as_string(hide_password=False),
                )
                command.upgrade(config, "head")
                yield schema_url, config
        finally:
            with admin.begin() as connection:
                connection.execute(DropSchema(schema, cascade=True))
    finally:
        admin.dispose()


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
            ROOT,
            compose_file_name="compose.yaml",
            env_file=str(env_file),
            services=["orders-db", "payments-db", "kafka"],
        ) as stack:
            run_compose(stack, "run", "--rm", "-T", "kafka-init")
            yield stack


@pytest.fixture(scope="module")
def orders_only(tmp_path_factory: pytest.TempPathFactory) -> Iterator[DockerCompose]:
    env_file = tmp_path_factory.mktemp("orders-only") / "empty.env"
    env_file.touch()
    with pytest.MonkeyPatch.context() as env:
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
