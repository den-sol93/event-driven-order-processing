"""Проверки команд Compose для проверяющего и сигнала SIGTERM при активных операциях."""

import json
import socket
import subprocess
import time
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path
from secrets import token_urlsafe
from urllib.parse import quote
from uuid import UUID, uuid4

import pytest
from conftest import (
    ROOT,
    compose_secret_files,
    run_compose,
    stand_database_url,
    stand_secret,
)
from httpx2 import Client
from psycopg.errors import InsufficientPrivilege
from sqlalchemy import Engine, create_engine, func, select, text, update
from sqlalchemy.exc import DBAPIError
from sqlalchemy.pool import NullPool
from testcontainers.compose import DockerCompose

from event_contracts.codec import ORDERS_TOPIC, decode_event, encode_event
from event_contracts.schemas import OrderCreated, OrderCreatedPayload
from order_service.persistence import orders, outbox
from payment_service import persistence as payment_db
from service_runtime.secrets import read_secret

ORDER_BODY = {"amount_minor": 1250, "currency": "RUB"}
LEGACY_IMAGE = (
    "ghcr.io/den-sol93/event-driven-order-processing"
    "@sha256:35a5da38ff5ab29a1a8ad597a45c07bf5b04326b342ae73838ccbd1c940aefd3"
)


@pytest.fixture
def application_stack(
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[DockerCompose]:
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        kafka_port = listener.getsockname()[1]
    monkeypatch.setenv("COMPOSE_PROJECT_NAME", f"order-app-test-{uuid4().hex}")
    monkeypatch.setenv("COMPOSE_PROFILES", "")
    for var in (
        "ORDER_SERVICE_PORT",
        "PAYMENT_SERVICE_PORT",
        "ORDERS_DB_PORT",
        "PAYMENTS_DB_PORT",
    ):
        monkeypatch.setenv(var, "0")
    monkeypatch.setenv("KAFKA_PORT", str(kafka_port))
    for var in ("KAFKA_BOOTSTRAP_SERVERS",):
        monkeypatch.delenv(var, raising=False)
    with compose_secret_files() as env_file:
        stack = DockerCompose(
            ROOT, compose_file_name="compose.yaml", env_file=str(env_file)
        )
        try:
            yield stack
        finally:
            run_compose(stack, "down", "--volumes", "--remove-orphans")


def up(stack: DockerCompose, *services: str) -> None:
    run_compose(
        stack,
        "up",
        "--build",
        "-d",
        "--wait",
        "--wait-timeout",
        "90",
        *services,
        timeout=300,
    )


def client(stack: DockerCompose, service: str, port: int) -> Client:
    mapped = stack.get_service_port(service, port)
    assert mapped is not None
    return Client(base_url=f"http://127.0.0.1:{mapped}", timeout=15, trust_env=False)


def observer(stack: DockerCompose, role: str, purpose: str = "db") -> Engine:
    url = stand_database_url(stack, role)
    if purpose != "db":
        url = url.set(
            username=f"{role}_{purpose}",
            password=read_secret(stand_secret(stack, role, purpose)),
        )
    return create_engine(
        url,
        poolclass=NullPool,
        connect_args={"connect_timeout": 5},
    )


def wait_until(
    check: Callable[[], bool], description: str, *, seconds: float = 20
) -> None:
    deadline = time.monotonic() + seconds
    while not check():
        assert time.monotonic() < deadline, description
        time.sleep(0.1)


def terminal(http: Client, order_id: UUID) -> bool:
    response = http.get(f"/orders/{order_id}")
    assert response.status_code == 200
    return response.json()["status"] in {"paid", "payment_failed"}


def is_published(engine: Engine, event_id: UUID) -> bool:
    with engine.connect() as conn:
        return (
            conn.scalar(
                select(outbox.c.published_at).where(outbox.c.event_id == event_id)
            )
            is not None
        )


def logs(stack: DockerCompose, service: str) -> list[dict[str, object]]:
    result = run_compose(stack, "logs", "--no-color", "--no-log-prefix", service)
    return [json.loads(line) for line in result.stdout.splitlines() if line.strip()]


def assert_secrets_hidden(output: str, passwords: list[str], source: str) -> None:
    forms = (
        variant
        for value in passwords
        for variant in (value, quote(value, safe=""), json.dumps(value)[1:-1])
    )
    if any(variant in output for variant in forms):
        pytest.fail(f"Пароль попал в {source}", pytrace=False)


def test_compose_secrets_stay_out_of_logs_and_survive_restart(
    application_stack: DockerCompose, monkeypatch: pytest.MonkeyPatch
) -> None:
    stack = application_stack
    passwords = []
    for role in ("orders", "payments"):
        for purpose in ("db", "migrator", "runtime"):
            file = stand_secret(stack, role, purpose)
            password = read_secret(file) + " ' @:/?#[]%$!\"\\ "
            file.write_text(password, encoding="utf-8")
            passwords.append(password)
    monkeypatch.setenv("LOG_LEVEL", "DEBUG")
    up(stack)

    config = run_compose(stack, "config", "--format", "json").stdout
    assert_secrets_hidden(config, passwords, "конфигурацию Compose")
    services = json.loads(config)["services"]
    for name in ("order", "payment"):
        db, migrator, runtime = (
            f"{name}s_{role}_password" for role in ("db", "migrator", "runtime")
        )
        for service, secrets in {
            f"{name}s-db": {db},
            f"{name}-service": {runtime},
            f"{name}-migrate": {migrator},
            f"{name}-provision": {db, migrator, runtime},
        }.items():
            assert {
                entry["source"] for entry in services[service]["secrets"]
            } == secrets
            container = run_compose(stack, "ps", "--all", "-q", service).stdout.strip()
            inspected = subprocess.check_output(
                ["docker", "inspect", container], text=True, timeout=10
            )
            assert_secrets_hidden(inspected, passwords, "конфигурацию контейнера")
            info = json.loads(inspected)[0]
            assert {
                mount["Destination"].removeprefix("/run/secrets/")
                for mount in info["Mounts"]
                if mount["Destination"].startswith("/run/secrets/")
            } == secrets
            image = info["Image"]
            image_config = subprocess.check_output(
                ["docker", "image", "inspect", "--format", "{{json .Config}}", image],
                text=True,
                timeout=10,
            )
            assert_secrets_hidden(image_config, passwords, "конфигурацию образа")

    with (
        client(stack, "order-service", 8000) as orders_api,
        client(stack, "payment-service", 8001) as payment_api,
    ):
        assert payment_api.get("/ready").status_code == 200
        response = orders_api.post("/orders", json=ORDER_BODY)
        assert response.status_code == 201
        assert_secrets_hidden(response.text, passwords, "ответ HTTP")
        order_id = UUID(response.json()["order_id"])
        wait_until(lambda: terminal(orders_api, order_id), "оплата обработана")
        expected = orders_api.get(f"/orders/{order_id}").json()

    before_restart = run_compose(stack, "logs", "--no-color", "--no-log-prefix")
    assert_secrets_hidden(
        before_restart.stdout + before_restart.stderr,
        passwords,
        "журналы до перезапуска",
    )
    order_logs = logs(stack, "order-service")
    assert {"INFO", "DEBUG"} <= {
        entry["level"] for entry in order_logs if entry["order_id"] == str(order_id)
    }

    for role in ("orders", "payments"):
        service = role.removesuffix("s")
        role_sql = ("exec", "-T", f"{role}-db", "psql", "-U", role, "-d", role, "-c")
        run_compose(stack, *role_sql, f"ALTER ROLE {role} SET log_statement = 'all'")
        try:
            run_compose(stack, "run", "--rm", "--no-deps", "-T", f"{service}-provision")
            sql_log = run_compose(stack, "logs", "--no-log-prefix", f"{role}-db")
            diagnostic = sql_log.stdout + sql_log.stderr
            assert "statement: SELECT current_user, current_database()" in diagnostic
            assert_secrets_hidden(diagnostic, passwords, "SQL-журнал")
            assert "SCRAM-SHA-256$" not in diagnostic
        finally:
            run_compose(stack, *role_sql, f"ALTER ROLE {role} RESET log_statement")

    wrong_file = stand_secret(stack, "orders", "runtime").with_name("wrong-password")
    wrong_password = token_urlsafe(32)
    wrong_file.write_text(wrong_password, encoding="utf-8")
    wrong_file.chmod(0o644)
    with monkeypatch.context() as environment:
        environment.setenv("ORDERS_RUNTIME_SECRET_FILE", str(wrong_file))
        with pytest.raises(subprocess.CalledProcessError) as failure:
            run_compose(stack, "run", "--rm", "--no-deps", "-T", "order-service")
    failed_start = failure.value.stdout + failure.value.stderr
    assert_secrets_hidden(
        failed_start, [*passwords, wrong_password], "ошибку подключения"
    )
    assert '"action": "Application startup failed. Exiting."' in failed_start
    database_logs = run_compose(stack, "logs", "--no-log-prefix", "orders-db")
    authentication = database_logs.stdout + database_logs.stderr
    assert_secrets_hidden(
        authentication, [*passwords, wrong_password], "журнал PostgreSQL"
    )
    assert "password authentication failed" in authentication

    run_compose(
        stack, "stop", "order-service", "payment-service", "orders-db", "payments-db"
    )
    up(stack)
    with (
        client(stack, "order-service", 8000) as orders_api,
        client(stack, "payment-service", 8001) as payment_api,
    ):
        assert orders_api.get("/ready").status_code == 200
        assert payment_api.get("/ready").status_code == 200
        response = orders_api.get(f"/orders/{order_id}")
        assert response.json() == expected
        assert_secrets_hidden(response.text, passwords, "ответ HTTP после перезапуска")

    after_restart = run_compose(stack, "logs", "--no-color", "--no-log-prefix")
    assert_secrets_hidden(
        after_restart.stdout + after_restart.stderr,
        passwords,
        "журналы после перезапуска",
    )


@pytest.mark.parametrize(
    "cold_start", [True, False], ids=["cold-start", "running-stack"]
)
def test_order_accepts_request_and_recovers_after_broker_outage(
    application_stack: DockerCompose,
    cold_start: bool,
) -> None:
    stack = application_stack
    if cold_start:
        up(stack, "kafka")
        run_compose(stack, "stop", "kafka")
        up(stack, "order-service")
        assert not run_compose(stack, "ps", "--all", "-q", "kafka-init").stdout.strip()
    else:
        up(stack)
        run_compose(stack, "stop", "kafka")
    original = run_compose(stack, "ps", "-q", "order-service").stdout.strip()
    assert original
    stopped = run_compose(stack, "ps", "--status", "exited", "-q", "kafka")
    assert stopped.stdout.strip()

    database = observer(stack, "orders")
    try:
        with client(stack, "order-service", 8000) as http:
            assert http.get("/health").json() == {"status": "ok"}
            assert http.get("/ready").status_code == 200
            response = http.post("/orders", json=ORDER_BODY)
            assert response.status_code == 201
            order_id = UUID(response.json()["order_id"])
            with database.connect() as conn:
                status = conn.scalar(
                    select(orders.c.status).where(orders.c.id == order_id)
                )
                entry = (
                    conn.execute(select(outbox).where(outbox.c.order_id == order_id))
                    .mappings()
                    .one()
                )
                event = decode_event(entry.payload)
                assert isinstance(event, OrderCreated)
                assert status == "pending_payment" and entry.published_at is None
                assert event.event_id == entry.event_id and event.order_id == order_id
                assert str(event.correlation_id) == response.json()["correlation_id"]
            up(stack, "payment-service")
            assert (
                run_compose(stack, "ps", "-q", "order-service").stdout.strip()
                == original
            )
            wait_until(
                lambda: terminal(http, order_id),
                "original order did not reach a terminal status",
            )
            wait_until(
                lambda: is_published(database, event.event_id),
                "outbox was not finalized",
            )
    finally:
        database.dispose()


def blocked_insert_pid(engine: Engine, table: str) -> int | None:
    with engine.connect() as conn:
        return (
            conn.execute(
                text(
                    "SELECT locks.pid FROM pg_locks AS locks "
                    "JOIN pg_stat_activity AS activity USING (pid) "
                    "WHERE locks.relation = to_regclass(:table) "
                    "AND locks.mode = 'RowExclusiveLock' AND NOT locks.granted "
                    "AND activity.query LIKE :query"
                ),
                {"table": table, "query": f"INSERT INTO {table}%"},
            )
            .scalars()
            .one_or_none()
        )


def backend_closed(engine: Engine, pid: int) -> bool:
    with engine.connect() as conn:
        return (
            conn.scalar(
                text("SELECT pid FROM pg_stat_activity WHERE pid = :pid"), {"pid": pid}
            )
            is None
        )


def assert_stopped(stack: DockerCompose, service: str) -> None:
    container = run_compose(stack, "ps", "--all", "-q", service).stdout.strip()
    assert container
    state = subprocess.run(
        ["docker", "inspect", "--format", "{{json .State}}", container],
        capture_output=True,
        check=True,
        text=True,
        timeout=10,
    )
    info = json.loads(state.stdout)
    assert not info["Running"] and not info["OOMKilled"]
    assert info["ExitCode"] in {0, 143}
    entries = logs(stack, service)
    assert any(entry["action"] == "Application shutdown complete." for entry in entries)
    assert all(entry["service"] == service for entry in entries)


def test_compose_one_command_and_sigterm_drains_active_work(
    application_stack: DockerCompose,
) -> None:
    stack = application_stack
    up(stack)
    orders_db, payments_db = observer(stack, "orders"), observer(stack, "payments")
    try:
        with (
            client(stack, "order-service", 8000) as http,
            client(stack, "payment-service", 8001) as pay,
        ):
            assert http.get("/ready").status_code == 200
            assert pay.get("/ready").status_code == 200
            assert pay.get("/health").json() == {"status": "ok"}
            with ThreadPoolExecutor(max_workers=2) as workers:
                with payments_db.begin() as pay_lock, orders_db.begin() as order_lock:
                    pay_lock.exec_driver_sql("LOCK TABLE payments IN SHARE MODE")
                    seed = http.post("/orders", json=ORDER_BODY)
                    assert seed.status_code == 201
                    seed_id = UUID(seed.json()["order_id"])
                    wait_until(
                        lambda: blocked_insert_pid(payments_db, "payments") is not None,
                        "Payment Service did not reach insert",
                    )
                    payment_pid = blocked_insert_pid(payments_db, "payments")
                    assert payment_pid is not None
                    order_lock.exec_driver_sql(
                        "LOCK TABLE outbox IN SHARE ROW EXCLUSIVE MODE"
                    )
                    order_lock.exec_driver_sql(
                        """
                        CREATE FUNCTION defer_outbox() RETURNS trigger LANGUAGE plpgsql
                        AS $$ BEGIN
                            NEW.next_attempt_at := 'infinity';
                            RETURN NEW;
                        END; $$
                        """
                    )
                    order_lock.exec_driver_sql(
                        "CREATE TRIGGER defer_outbox BEFORE INSERT ON outbox "
                        "FOR EACH ROW EXECUTE FUNCTION defer_outbox()"
                    )
                    request = workers.submit(http.post, "/orders", json=ORDER_BODY)
                    wait_until(
                        lambda: blocked_insert_pid(orders_db, "outbox") is not None,
                        "Order Service did not reach outbox insert",
                    )
                    order_pid = blocked_insert_pid(orders_db, "outbox")
                    assert order_pid is not None
                    started = time.monotonic()
                    # В конфигурации сервисов SIGTERM явно задан сигналом остановки Compose.
                    stopping = workers.submit(
                        run_compose,
                        stack,
                        "stop",
                        "order-service",
                        "payment-service",
                        timeout=25,
                    )
                    wait_until(
                        lambda: all(
                            any(
                                entry["action"] == "Shutting down"
                                for entry in logs(stack, service)
                            )
                            for service in ("order-service", "payment-service")
                        ),
                        "SIGTERM did not reach both HTTP servers",
                        seconds=4,
                    )
                response = request.result(timeout=10)
                assert response.status_code == 201
                second_id = UUID(response.json()["order_id"])
                stopping.result(timeout=21)
                assert time.monotonic() - started < 20
            assert_stopped(stack, "order-service")
            assert_stopped(stack, "payment-service")
            wait_until(
                lambda: (
                    backend_closed(orders_db, order_pid)
                    and backend_closed(payments_db, payment_pid)
                ),
                "service database connections remained open",
                seconds=5,
            )
            with orders_db.connect() as conn:
                assert (
                    conn.scalar(select(orders.c.status).where(orders.c.id == second_id))
                    == "pending_payment"
                )
                pending = conn.execute(
                    select(outbox.c.event_id, outbox.c.published_at).where(
                        outbox.c.order_id == second_id
                    )
                ).one()
                assert pending.published_at is None
            with payments_db.connect() as conn:
                assert (
                    conn.scalar(
                        select(payment_db.payments.c.order_id).where(
                            payment_db.payments.c.order_id == seed_id
                        )
                    )
                    == seed_id
                )
                assert conn.scalar(
                    select(payment_db.outbox.c.event_id).where(
                        payment_db.outbox.c.order_id == seed_id
                    )
                )
                assert (
                    conn.scalar(
                        select(payment_db.payments.c.id).where(
                            payment_db.payments.c.order_id == second_id
                        )
                    )
                    is None
                )
            for name, action, order in (
                ("order-service", "Order created", seed_id),
                ("payment-service", "Payment result committed", seed_id),
            ):
                entry = next(
                    item
                    for item in logs(stack, name)
                    if item["action"] == action and item["order_id"] == str(order)
                )
                assert entry["correlation_id"] == seed.json()["correlation_id"]
                assert entry["event_id"] and entry["time"] and entry["level"] == "INFO"
            with orders_db.begin() as writer:
                writer.exec_driver_sql("DROP TRIGGER defer_outbox ON outbox")
                writer.execute(
                    update(outbox)
                    .where(outbox.c.event_id == pending.event_id)
                    .values(next_attempt_at=func.now())
                )
            up(stack, "order-service", "payment-service")
            with client(stack, "order-service", 8000) as restarted:
                wait_until(
                    lambda: (
                        terminal(restarted, seed_id) and terminal(restarted, second_id)
                    ),
                    "in-flight orders did not recover",
                )
            wait_until(
                lambda: is_published(orders_db, pending.event_id),
                "recovered outbox was not finalized",
            )
    finally:
        orders_db.dispose()
        payments_db.dispose()


def application_identity(stack: DockerCompose) -> dict[str, str]:
    identities = {}
    for service in ("order-service", "payment-service"):
        container = run_compose(stack, "ps", "-q", service).stdout.strip()
        assert container
        identities[service] = subprocess.check_output(
            [
                "docker",
                "inspect",
                "--format",
                "{{.Id}} {{.State.Pid}} {{.State.StartedAt}} {{.RestartCount}}",
                container,
            ],
            text=True,
            timeout=10,
        ).strip()
    return identities


def create_order(http: Client) -> UUID:
    response = http.post("/orders", json=ORDER_BODY)
    assert response.status_code == 201
    return UUID(response.json()["order_id"])


def order_event(database: Engine, order_id: UUID) -> UUID:
    with database.connect() as conn:
        event_id = conn.execute(
            select(outbox.c.event_id).where(outbox.c.order_id == order_id)
        ).scalar_one()
    assert isinstance(event_id, UUID)
    return event_id


def start_database(stack: DockerCompose, service: str) -> None:
    run_compose(stack, "up", "--no-build", "--wait", "--wait-timeout", "45", service)


def payment_offset(stack: DockerCompose, partition: int) -> int | None:
    result = run_compose(
        stack,
        "exec",
        "-T",
        "kafka",
        "/opt/kafka/bin/kafka-consumer-groups.sh",
        "--bootstrap-server",
        "kafka:29092",
        "--describe",
        "--group",
        "payment-service.v1",
        timeout=15,
    )
    for row in result.stdout.splitlines():
        fields = row.split()
        if fields[:3] == ["payment-service.v1", "orders.events.v1", str(partition)]:
            return None if fields[3] == "-" else int(fields[3])
    return None


def test_orders_database_returns_without_restarting_apps_with_pending_outbox(
    application_stack: DockerCompose,
) -> None:
    stack = application_stack
    up(stack)
    original = application_identity(stack)
    database = observer(stack, "orders")
    try:
        with client(stack, "order-service", 8000) as http:
            assert http.get("/ready").status_code == 200
            old_order = create_order(http)
            wait_until(lambda: terminal(http, old_order), "Первый заказ обработан")
            old_body = http.get(f"/orders/{old_order}").json()

            run_compose(stack, "stop", "kafka")
            pending = create_order(http)
            event = order_event(database, pending)
            assert not is_published(database, event)
            run_compose(stack, "stop", "orders-db")
            wait_until(
                lambda: http.get("/ready").status_code == 503,
                "Order Service не отразил потерю PostgreSQL",
            )
            assert http.get("/health").json() == {"status": "ok"}
            for response in (
                http.get(f"/orders/{old_order}"),
                http.post("/orders", json=ORDER_BODY),
            ):
                assert response.status_code == 503
                assert response.json() == {"detail": "Orders database unavailable"}
            assert application_identity(stack) == original

            start_database(stack, "orders-db")
            database.dispose()
            database = observer(stack, "orders")
            wait_until(
                lambda: http.get("/ready").status_code == 200, "Orders DB не вернулась"
            )
            assert http.get(f"/orders/{old_order}").json() == old_body
            assert order_event(database, pending) == event
            assert not is_published(database, event)
            run_compose(
                stack, "up", "--no-build", "--wait", "--wait-timeout", "45", "kafka"
            )
            wait_until(
                lambda: terminal(http, pending), "Outbox не обработал заказ", seconds=90
            )
            wait_until(
                lambda: is_published(database, event), "Outbox не подтвердил публикацию"
            )
            new_order = create_order(http)
            wait_until(lambda: terminal(http, new_order), "Новый заказ не обработан")
            assert application_identity(stack) == original
    finally:
        database.dispose()


def test_payments_database_loss_during_kafka_transaction_replays_without_duplicate(
    application_stack: DockerCompose,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stack = application_stack
    monkeypatch.setenv("LOG_LEVEL", "DEBUG")
    up(stack)
    original = application_identity(stack)
    orders_db, payments_db = observer(stack, "orders"), observer(stack, "payments")
    try:
        with (
            client(stack, "order-service", 8000) as http,
            client(stack, "payment-service", 8001) as pay,
        ):
            assert pay.get("/ready").status_code == 200
            with payments_db.connect() as lock:
                lock.exec_driver_sql("LOCK TABLE payments IN SHARE MODE")
                order_id = create_order(http)
                event_id = order_event(orders_db, order_id)
                wait_until(
                    lambda: blocked_insert_pid(payments_db, "payments") is not None,
                    "Потребитель не начал транзакцию",
                )
                received = next(
                    entry
                    for entry in logs(stack, "payment-service")
                    if entry["action"] == "Kafka event received"
                    and entry["event_id"] == str(event_id)
                )
                partition, offset = received["partition"], received["offset"]
                assert isinstance(partition, int) and isinstance(offset, int)
                before = payment_offset(stack, partition)
                assert before is None or before <= offset
                try:
                    run_compose(stack, "stop", "payments-db")
                finally:
                    lock.invalidate()

            wait_until(
                lambda: pay.get("/ready").status_code == 503, "Payments DB недоступна"
            )
            assert pay.get("/health").json() == {"status": "ok"}
            assert http.get("/ready").status_code == 200
            assert http.get(f"/orders/{order_id}").json()["status"] == "pending_payment"
            assert payment_offset(stack, partition) == before
            assert application_identity(stack) == original

            start_database(stack, "payments-db")
            payments_db.dispose()
            payments_db = observer(stack, "payments")
            wait_until(
                lambda: pay.get("/ready").status_code == 200, "Payments DB не вернулась"
            )
            wait_until(
                lambda: terminal(http, order_id), "Kafka не доставила событие повторно"
            )
            wait_until(
                lambda: payment_offset(stack, partition) == offset + 1,
                "Позиция группы не продвинулась после коммита",
            )
            wait_until(
                lambda: is_published(orders_db, event_id),
                "Исходная публикация не подтверждена",
            )
            with orders_db.begin() as writer:
                writer.execute(
                    update(outbox)
                    .where(outbox.c.event_id == event_id)
                    .values(published_at=None, next_attempt_at=func.now())
                )
            wait_until(
                lambda: payment_offset(stack, partition) == offset + 2,
                "Повторная запись не подтверждена после дедупликации",
            )
            with payments_db.connect() as conn:
                for table in (payment_db.payments, payment_db.outbox):
                    count = conn.scalar(
                        select(func.count())
                        .select_from(table)
                        .where(table.c.order_id == order_id)
                    )
                    assert count == 1
            new_order = create_order(http)
            wait_until(lambda: terminal(http, new_order), "Новый заказ не обработан")
            assert application_identity(stack) == original
    finally:
        orders_db.dispose()
        payments_db.dispose()


def test_sigterm_interrupts_database_outage_backoff(
    application_stack: DockerCompose,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stack = application_stack
    monkeypatch.setenv("LOG_LEVEL", "DEBUG")
    up(stack, "order-service")
    run_compose(stack, "stop", "orders-db")
    wait_until(
        lambda: any(
            entry["action"] == "Outbox database unavailable"
            and entry.get("delay_seconds") == 8
            for entry in logs(stack, "order-service")
        ),
        "Издатель не достиг максимальной задержки",
        seconds=60,
    )
    run_compose(stack, "stop", "order-service", timeout=12)
    assert_stopped(stack, "order-service")
    assert not any(
        entry["action"] == "Background work exceeded shutdown deadline"
        for entry in logs(stack, "order-service")
    )


def assert_runtime_privileges(stack: DockerCompose, database: str) -> None:
    table = database
    with observer(stack, database, "runtime").connect() as conn:
        attributes = conn.exec_driver_sql(
            "SELECT rolname, rolsuper, rolcreatedb, rolcreaterole, "
            "rolreplication, rolbypassrls, rolinherit FROM pg_roles WHERE rolname = current_user"
        ).one()
        assert tuple(attributes) == (f"{database}_runtime", *[False] * 6)
        assert (
            conn.exec_driver_sql(
                "SELECT count(*) FROM pg_auth_members JOIN pg_roles AS role "
                "ON role.oid = member WHERE role.rolname = current_user"
            ).scalar_one()
            == 0
        )
        assert (
            conn.exec_driver_sql(
                "SELECT pg_get_userbyid(datdba) FROM pg_database WHERE datname=current_database()"
            ).scalar_one()
            == database
        )
        assert (
            conn.exec_driver_sql(
                "SELECT pg_get_userbyid(nspowner) FROM pg_namespace WHERE nspname='public'"
            ).scalar_one()
            == "pg_database_owner"
        )
        tables = conn.exec_driver_sql(
            "SELECT relname, pg_get_userbyid(relowner) FROM pg_class "
            "WHERE relnamespace='public'::regnamespace AND relkind='r'"
        ).all()
        assert {name: owner for name, owner in tables} == dict.fromkeys(
            (table, "outbox", "processed_events", "alembic_version"),
            f"{database}_migrator",
        )
        assert conn.exec_driver_sql(
            "SELECT has_database_privilege('postgres','CONNECT'), "
            "has_database_privilege(current_database(),'TEMP'), "
            "has_schema_privilege('public','CREATE'), "
            "has_any_column_privilege('public.outbox','UPDATE WITH GRANT OPTION'), "
            "has_table_privilege('public.alembic_version','SELECT')"
        ).one() == (False, False, False, False, False)
        assert (
            conn.exec_driver_sql(
                "SELECT count(*) FROM pg_class WHERE relnamespace='public'::regnamespace "
                "AND relkind='S'"
            ).scalar_one()
            == 0
        )
        conn.rollback()
        for statement in (
            "CREATE TABLE public.permission_probe (id int)",
            "CREATE TEMP TABLE permission_probe (id int)",
            "CREATE SCHEMA permission_probe",
            f"ALTER TABLE public.{table} ADD COLUMN permission_probe int",
            f"DROP TABLE public.{table}",
            f"TRUNCATE public.{table}",
            f"DELETE FROM public.{table}",
            "UPDATE public.outbox SET topic = 'permission_probe'",
            "SELECT created_at FROM public.outbox",
            "UPDATE public.alembic_version SET version_num = 'permission_probe'",
            "CREATE ROLE permission_probe",
            f"ALTER ROLE {database}_runtime SUPERUSER",
            f"GRANT {database}_migrator TO {database}_runtime",
            f"SET ROLE {database}_migrator",
            f"SET ROLE {database}",
        ):
            with pytest.raises(DBAPIError) as rejected:
                conn.exec_driver_sql(statement)
            assert isinstance(rejected.value.orig, InsufficientPrivilege), statement
            assert rejected.value.orig.sqlstate == "42501"
            conn.rollback()
    with observer(stack, database, "migrator").connect() as conn:
        assert conn.exec_driver_sql(
            "SELECT rolsuper, rolcreatedb, rolcreaterole, rolreplication, rolbypassrls "
            "FROM pg_roles WHERE rolname = current_user"
        ).one() == (False, False, False, False, False)
        assert conn.exec_driver_sql(
            "SELECT has_schema_privilege('public','CREATE')"
        ).scalar_one()
        # Следующая ревизия может создавать таблицы и изменять прежние.
        conn.exec_driver_sql("CREATE TABLE public.migration_probe (id integer)")
        conn.exec_driver_sql(
            f"ALTER TABLE public.{table} ADD COLUMN migration_probe integer"
        )
        assert conn.execute(
            text(
                "SELECT has_column_privilege(:role, :table, 'migration_probe', 'SELECT'), "
                "has_column_privilege(:role, :table, 'migration_probe', 'INSERT')"
            ),
            {"role": f"{database}_runtime", "table": f"public.{table}"},
        ).one() == (False, False)
        conn.exec_driver_sql("DROP TABLE public.migration_probe")
        conn.rollback()


def seed_order(runtime: Engine, order_id: UUID) -> None:
    now = datetime.now(UTC)
    event = OrderCreated(
        event_id=uuid4(),
        order_id=order_id,
        correlation_id=uuid4(),
        schema_version=1,
        occurred_at=now,
        event_type="order.created",
        payload=OrderCreatedPayload(amount_minor=1250, currency="RUB"),
    )
    with runtime.begin() as writer:
        writer.execute(
            orders.insert().values(
                id=order_id,
                correlation_id=event.correlation_id,
                amount_minor=1250,
                currency="RUB",
                status="pending_payment",
                created_at=now,
            )
        )
        writer.execute(
            outbox.insert().values(
                event_id=event.event_id,
                order_id=order_id,
                topic=ORDERS_TOPIC,
                payload=encode_event(event),
                created_at=now,
            )
        )


def test_runtime_roles_allow_business_flows_and_reject_admin_sql(
    application_stack: DockerCompose,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stack = application_stack
    monkeypatch.setenv("LOG_LEVEL", "DEBUG")
    up(stack)
    for role in ("orders", "payments"):
        assert_runtime_privileges(stack, role)
    with client(stack, "order-service", 8000) as http:
        requested = create_order(http)
        other = UUID(int=requested.int ^ 1)
        runtime = observer(stack, "orders", "runtime")
        try:
            seed_order(runtime, other)
        finally:
            runtime.dispose()
        for order_id in (requested, other):
            wait_until(lambda: terminal(http, order_id), "Заказ остался без результата")
        statuses = {
            http.get(f"/orders/{order_id}").json()["status"]
            for order_id in (requested, other)
        }
        assert statuses == {"paid", "payment_failed"}
        marker = f"sensitive-{uuid4().hex}"
        for response in (
            http.post("/orders", json={"amount_minor": marker, "currency": "RUB"}),
            http.post("/orders", json={**ORDER_BODY, marker: marker}),
            http.post(
                "/orders",
                content=f'{{"currency":"{marker}"',
                headers={"Content-Type": "application/json"},
            ),
        ):
            assert response.status_code == 422 and marker not in response.text
        assert (
            marker
            not in run_compose(stack, "logs", "--no-log-prefix", "order-service").stdout
        )


def legacy_stack(stack: DockerCompose, directory: Path) -> DockerCompose:
    config = json.loads(run_compose(stack, "config", "--format", "json").stdout)
    services = config["services"]
    for database in ("orders", "payments"):
        service = database.removesuffix("s")
        secret = f"{database}_db_password"
        del services[f"{service}-provision"]
        migration = services[f"{service}-migrate"]
        migration["command"] = [
            "alembic",
            "-c",
            f"migrations/{service}/alembic.ini",
            "upgrade",
            "head",
        ]
        migration["depends_on"] = {f"{database}-db": {"condition": "service_healthy"}}
        for definition in (migration, services[f"{service}-service"]):
            definition.pop("build")
            definition["image"] = LEGACY_IMAGE
            definition["secrets"] = [{"source": secret}]
            definition["environment"].update(
                {
                    f"{database.upper()}_DATABASE_URL": f"postgresql+psycopg://{database}@{database}-db:5432/{database}",
                    f"{database.upper()}_DATABASE_PASSWORD_FILE": f"/run/secrets/{secret}",
                }
            )
    path = directory / "legacy.json"
    path.write_text(json.dumps(config), encoding="utf-8")
    return DockerCompose(ROOT, compose_file_name=str(path), env_file=stack.env_file)


def outbox_snapshot(
    stack: DockerCompose, database: str, order_id: UUID
) -> tuple[object, ...]:
    engine = observer(stack, database)
    try:
        event_id = order_event(engine, order_id)
        wait_until(lambda: is_published(engine, event_id), "Outbox ещё не опубликован")
        with engine.connect() as conn:
            return tuple(
                conn.execute(select(outbox).where(outbox.c.event_id == event_id)).one()
            )
    finally:
        engine.dispose()


def test_upgrade_v1_with_existing_volumes_and_repeated_migrations(
    application_stack: DockerCompose,
    tmp_path: Path,
) -> None:
    stack = application_stack
    legacy = legacy_stack(stack, tmp_path)
    run_compose(
        legacy,
        "up",
        "--no-build",
        "-d",
        "--wait",
        "--wait-timeout",
        "90",
        "order-service",
        "payment-service",
        timeout=300,
    )
    with client(legacy, "order-service", 8000) as http:
        existing = create_order(http)
        wait_until(
            lambda: terminal(http, existing), "Релиз не обработал исходный заказ"
        )
        order_before = http.get(f"/orders/{existing}").json()
        outboxes_before = {
            role: outbox_snapshot(legacy, role, existing)
            for role in ("orders", "payments")
        }
        engine = observer(legacy, "payments")
        try:
            with engine.connect() as conn:
                payment_before = tuple(
                    conn.execute(
                        select(payment_db.payments).where(
                            payment_db.payments.c.order_id == existing
                        )
                    ).one()
                )
                assert conn.exec_driver_sql(
                    "SELECT rolsuper FROM pg_roles WHERE rolname=current_user"
                ).scalar_one()
        finally:
            engine.dispose()
        run_compose(legacy, "stop", "kafka")
        pending = create_order(http)
        engine = observer(legacy, "orders")
        try:
            pending_event = order_event(engine, pending)
            assert not is_published(engine, pending_event)
        finally:
            engine.dispose()

    run_compose(legacy, "stop", "order-service", "payment-service")
    up(stack)
    for service in (
        "order-provision",
        "payment-provision",
        "order-migrate",
        "payment-migrate",
    ):
        run_compose(stack, "run", "--rm", "--no-deps", "-T", service)
    for role in ("orders", "payments"):
        assert_runtime_privileges(stack, role)
        assert outbox_snapshot(stack, role, existing) == outboxes_before[role]
    engine = observer(stack, "payments")
    try:
        with engine.connect() as conn:
            assert (
                tuple(
                    conn.execute(
                        select(payment_db.payments).where(
                            payment_db.payments.c.order_id == existing
                        )
                    ).one()
                )
                == payment_before
            )
    finally:
        engine.dispose()
    with client(stack, "order-service", 8000) as http:
        assert http.get(f"/orders/{existing}").json() == order_before
        wait_until(
            lambda: terminal(http, pending),
            "Старый outbox не продолжил обработку",
            seconds=90,
        )
        assert outbox_snapshot(stack, "orders", pending)[0] == pending_event
        new_order = create_order(http)
        wait_until(lambda: terminal(http, new_order), "Новый заказ не обработан")
