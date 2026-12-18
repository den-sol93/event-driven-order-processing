"""Показать обработку заказа и восстановление после остановки Kafka."""

import argparse
import json
import math
import os
import subprocess
import webbrowser
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager, suppress
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic, sleep
from typing import Any, cast
from urllib.error import HTTPError
from urllib.request import ProxyHandler, Request, build_opener
from uuid import UUID, uuid4

from service_runtime.secrets import initialize_secrets

TOPIC = "orders.events.v1"
GROUP = "payment-service.v1"
KAFKA_BIN = "/opt/kafka/bin"
POLL_INTERVAL = 0.25
POLL_TIMEOUT = 30
RECOVERY_TIMEOUT = 90
CLEANUP_RETRY_DELAY = 1
PREBUILT_FLAGS = ("--no-build", "--pull", "never")
OFFLINE_PREPARATION = (
    "До отключения сети выполните uv sync --locked, подготовьте образ приложения "
    "(например, docker build -t <образ> .) и загрузите инфраструктуру командой "
    "docker compose -f compose.yaml "
    "-f compose.demo.yaml pull --ignore-buildable. "
    "Также можно импортировать сохранённые образы командой docker load."
)


@dataclass(frozen=True)
class Order:
    id: str
    correlation_id: str
    post_ms: int
    started_at: float


class OfflinePreparationError(RuntimeError):
    """Окружение не готово к автономному запуску."""


def json_object(raw: str | bytes) -> dict[str, Any]:
    result = json.loads(raw)
    if not isinstance(result, dict):
        raise ValueError("Expected a JSON object")
    return cast(dict[str, Any], result)


def elapsed_ms(started_at: float) -> int:
    return round((monotonic() - started_at) * 1000)


def emit(**fields: object) -> None:
    print(json.dumps(fields, ensure_ascii=False), flush=True)


def request(
    api: str, path: str, *, data: bytes | None = None
) -> tuple[int, dict[str, Any]]:
    headers = {"Content-Type": "application/json"} if data is not None else {}
    opener = build_opener(ProxyHandler({}))
    try:
        response = opener.open(Request(f"{api}{path}", data, headers), timeout=5)
    except HTTPError as error:
        with error:
            return error.code, json_object(error.read())
    with response as reply:
        return reply.status, json_object(reply.read())


class Demo:
    def __init__(
        self,
        *,
        interactive: bool = False,
        image: str | None = None,
        offline: bool = False,
    ) -> None:
        if offline and not image:
            raise OfflinePreparationError(
                "--offline требует --image с локальным образом."
            )
        self.project = f"mvp120-demo-{uuid4().hex[:12]}"
        self.interactive = interactive
        self.image = image
        self.offline = offline
        self.compose_files = ["--file", "compose.yaml", "--file", "compose.demo.yaml"]
        self.api = ""
        # Значения примера перекрывают настройки вызывающей оболочки только для Compose.
        self.settings = os.environ.copy()
        for line in Path(".env.example").read_text(encoding="utf-8").splitlines():
            if line and not line.startswith("#"):
                name, value = line.split("=", 1)
                self.settings[name] = value
        if interactive:
            self.settings["LOG_LEVEL"] = "DEBUG"
        if image is not None:
            self.settings["ORDER_PROCESSING_IMAGE"] = image
            self.compose_files.extend(("--file", "compose.image.yaml"))

    def pause(self, explanation: str) -> None:
        if self.interactive:
            print(f"\n{explanation}", flush=True)
            if self.offline:
                input("Enter — продолжить: ")
                return
            while input("Enter — продолжить, s — открыть Swagger UI: ").lower() == "s":
                url = f"{self.api}/docs"
                if not webbrowser.open(url):
                    print(f"Откройте Swagger UI по адресу {url}", flush=True)

    def show(self, title: str, **fields: object) -> None:
        if self.interactive:
            print(title, flush=True)
            emit(**fields)

    def show_api(self) -> None:
        if not self.interactive:
            return
        for path, data, expected in (
            ("/health", None, 200),
            ("/ready", None, 200),
            ("/orders", b'{"amount_minor":"invalid","currency":"RUB"}', 422),
        ):
            status, body = request(self.api, path, data=data)
            method = "POST" if data is not None else "GET"
            self.show(f"Ответ {method} {path}", http_status=status, body=body)
            if status != expected:
                raise RuntimeError(f"Ожидался HTTP {expected} для {method} {path}")

    def new_order(self) -> Order:
        started_at = monotonic()
        status, order = request(
            self.api, "/orders", data=b'{"amount_minor":1250,"currency":"RUB"}'
        )
        post_ms = elapsed_ms(started_at)
        self.show("Ответ POST /orders", http_status=status, body=order)
        if status != 201 or order["status"] != "pending_payment":
            raise RuntimeError(
                "Expected HTTP 201 and pending_payment from POST /orders"
            )
        return Order(
            str(UUID(order["order_id"])),
            str(UUID(order["correlation_id"])),
            post_ms,
            started_at,
        )

    def wait_terminal(
        self, order: Order, *, timeout: int = POLL_TIMEOUT
    ) -> dict[str, Any]:
        deadline = monotonic() + timeout
        path = f"/orders/{order.id}"
        while monotonic() < deadline:
            status, current = request(self.api, path)
            if status != 200:
                raise RuntimeError("Expected HTTP 200 from GET /orders")
            if current["status"] in {"paid", "payment_failed"}:
                self.show(f"Ответ GET {path}", http_status=status, body=current)
                return current
            sleep(POLL_INTERVAL)
        raise TimeoutError(f"Order {order.id} did not reach a terminal status")

    def show_logs(self, order: Order) -> None:
        if not self.interactive:
            return
        lines = self.compose(
            "logs", "--no-color", "--no-log-prefix", "order-service", "payment-service"
        )
        records = []
        for line in lines.splitlines():
            try:
                record = json_object(line)
            except ValueError:
                continue
            if not (
                record.get("order_id") == order.id
                and record.get("correlation_id") == order.correlation_id
                and record.get("service") in ("order-service", "payment-service")
                and isinstance(record.get("time"), str)
                and record["time"]
                and isinstance(record.get("action"), str)
                and record["action"]
                and (
                    record.get("level") == "DEBUG"
                    or (
                        record.get("level") == "WARNING"
                        and record["action"] == "Outbox retry scheduled"
                    )
                )
            ):
                continue
            fields = {
                name: record[name]
                for name in (
                    "time",
                    "level",
                    "service",
                    "action",
                    "order_id",
                    "correlation_id",
                )
            }
            for name in ("event_id", "topic"):
                if isinstance(record.get(name), str):
                    fields[name] = record[name]
            for name in ("partition", "offset", "committed_offset", "attempt"):
                if type(record.get(name)) is int:
                    fields[name] = record[name]
            for name in ("duration_ms", "delay_seconds"):
                value = record.get(name)
                if type(value) is int or (
                    type(value) is float and math.isfinite(value)
                ):
                    fields[name] = value
            records.append(fields)
        if not records:
            raise RuntimeError(
                f"В журналах нет диагностических записей для заказа {order.id}."
            )
        print("Записи из журналов сервисов для этого заказа", flush=True)
        for record in sorted(records, key=lambda entry: entry["time"]):
            print(json.dumps(record, ensure_ascii=False), flush=True)

    def docker(self, *args: str, timeout: int = 30) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            ["docker", *args],
            env=self.settings,
            capture_output=True,
            encoding="utf-8",
            check=False,
            timeout=timeout,
        )

    def compose(self, *args: str, timeout: int = 30) -> str:
        result = self.docker(
            "compose",
            *self.compose_files,
            "--env-file",
            ".env.example",
            "--project-name",
            self.project,
            *args,
            timeout=timeout,
        )
        if result.returncode:
            raise RuntimeError(
                f"Docker Compose command failed: {' '.join(args)}\n{result.stderr}"
            )
        return result.stdout.strip()

    def check_offline_environment(self) -> None:
        try:
            engine = self.docker("info", "--format", "{{.ServerVersion}}")
        except OSError, subprocess.TimeoutExpired:
            raise OfflinePreparationError(
                "Docker Engine недоступен. Запустите Docker."
            ) from None
        if engine.returncode:
            raise OfflinePreparationError("Docker Engine недоступен. Запустите Docker.")
        try:
            self.compose("version", "--short")
        except RuntimeError, subprocess.TimeoutExpired:
            raise OfflinePreparationError(
                "Docker Compose недоступен. Проверьте установку."
            ) from None
        try:
            services = json_object(self.compose("config", "--format", "json"))[
                "services"
            ]
        except KeyError, ValueError, RuntimeError, subprocess.TimeoutExpired:
            raise OfflinePreparationError(
                "Не удалось прочитать конфигурацию Compose для демо."
            ) from None
        if not isinstance(services, dict) or not services:
            raise OfflinePreparationError(
                "В конфигурации Compose для демо нет сервисов."
            )
        images = set()
        for name, service in services.items():
            if (
                not isinstance(service, dict)
                or "build" in service
                or not isinstance(service.get("image"), str)
                or not service["image"]
            ):
                raise OfflinePreparationError(
                    f"Сервис {name} должен использовать готовый образ."
                )
            images.add(service["image"])
        missing = []
        for image in sorted(images):
            try:
                result = self.docker("image", "inspect", "--", image)
            except subprocess.TimeoutExpired:
                raise OfflinePreparationError(
                    "Docker не ответил при проверке локальных образов."
                ) from None
            if result.returncode:
                missing.append(image)
        if missing:
            raise OfflinePreparationError(
                f"Нет локальных образов: {', '.join(missing)}. {OFFLINE_PREPARATION}"
            )

    def outbox(self, order: Order) -> dict[str, Any]:
        query = f"""
SELECT json_build_object(
    'order_id', o.id, 'correlation_id', o.correlation_id, 'status', o.status,
    'event_id', b.event_id, 'topic', b.topic, 'published_at', b.published_at,
    'attempts', b.attempts
)
FROM orders o JOIN outbox b ON b.order_id = o.id WHERE o.id = '{order.id}';
"""
        result = self.compose(
            "exec",
            "-T",
            "orders-db",
            "psql",
            "-X",
            "-U",
            "orders",
            "-d",
            "orders",
            "-Atc",
            query,
        ).splitlines()
        if len(result) != 1:
            raise RuntimeError(f"Expected a single order and outbox row for {order.id}")
        return json_object(result[0])

    def offsets(self) -> dict[int, int]:
        rows = self.compose(
            "exec",
            "-T",
            "kafka",
            f"{KAFKA_BIN}/kafka-consumer-groups.sh",
            "--bootstrap-server",
            "kafka:29092",
            "--group",
            GROUP,
            "--describe",
            "--timeout",
            "5000",
        )
        offsets = {}
        for row in rows.splitlines():
            fields = row.split()
            if (
                len(fields) >= 4
                and fields[:2] == [GROUP, TOPIC]
                and fields[3].isdigit()
            ):
                offsets[int(fields[2])] = int(fields[3])
        return offsets

    def record_matches(
        self, partition: int, offset: int, outbox: dict[str, Any]
    ) -> bool:
        result = self.compose(
            "exec",
            "-T",
            "kafka",
            f"{KAFKA_BIN}/kafka-console-consumer.sh",
            "--bootstrap-server",
            "kafka:29092",
            "--topic",
            TOPIC,
            "--partition",
            str(partition),
            "--offset",
            str(offset),
            "--max-messages",
            "1",
            "--timeout-ms",
            "5000",
            "--formatter-property",
            "print.offset=true",
            "--formatter-property",
            "print.key=true",
        ).splitlines()
        if len(result) != 1:
            raise RuntimeError("Expected one Kafka record")
        offset_field, key, payload = result[0].split("\t", 2)
        if offset_field != f"Offset:{offset}":
            raise RuntimeError("Unexpected Kafka record offset")
        if key != outbox["order_id"]:
            return False
        event = json_object(payload)
        if (
            event["event_type"] != "order.created"
            or outbox["topic"] != TOPIC
            or any(
                event[field] != outbox[field]
                for field in ("order_id", "event_id", "correlation_id")
            )
        ):
            raise RuntimeError("Kafka, PostgreSQL and HTTP refer to different data")
        return True

    def wait_delivery(
        self, order: Order, terminal: dict[str, Any], previous: dict[int, int]
    ) -> tuple[dict[str, Any], dict[str, object], dict[int, int]]:
        deadline = monotonic() + POLL_TIMEOUT
        checked = previous.copy()
        while monotonic() < deadline:
            outbox = self.outbox(order)
            current = self.offsets()
            if not outbox["published_at"]:
                sleep(POLL_INTERVAL)
                continue
            for partition, position in current.items():
                match = next(
                    (
                        offset
                        for offset in range(
                            position - 1, checked.get(partition, 0) - 1, -1
                        )
                        if self.record_matches(partition, offset, outbox)
                    ),
                    None,
                )
                checked[partition] = position
                if match is None:
                    continue
                if (
                    terminal["order_id"] != order.id
                    or terminal["correlation_id"] != order.correlation_id
                    or outbox["order_id"] != order.id
                    or outbox["correlation_id"] != order.correlation_id
                    or terminal["status"] != outbox["status"]
                ):
                    raise RuntimeError(
                        "Kafka, PostgreSQL and HTTP refer to different data"
                    )
                kafka = {
                    "group": GROUP,
                    "partition": partition,
                    "record_offset": match,
                    "committed_before": previous.get(partition),
                    "committed_after": current[partition],
                }
                return outbox, kafka, current
            sleep(POLL_INTERVAL)
        raise TimeoutError(
            f"No publication and committed offset found for order {order.id}"
        )

    @contextmanager
    def cleanup_stand(self) -> Iterator[None]:
        flags = ("--rmi", "local") if self.image is None else ()
        try:
            yield
        except KeyboardInterrupt, subprocess.TimeoutExpired:
            # Docker может закончить создание контейнера после остановки клиента Compose.
            with suppress(RuntimeError, subprocess.TimeoutExpired):
                self.compose("down", "--volumes", *flags, timeout=90)
            sleep(CLEANUP_RETRY_DELAY)
            raise
        finally:
            self.compose("down", "--volumes", *flags, timeout=90)

    def run(self) -> None:
        with (
            TemporaryDirectory(prefix="order-demo-secrets-") as directory,
            ExitStack() as cleanup,
        ):
            self.settings.update(initialize_secrets(Path(directory)))
            if self.offline:
                self.check_offline_environment()
            cleanup.enter_context(self.cleanup_stand())
            if self.interactive:
                print(
                    f"Запускаем изолированный стенд {self.project} с LOG_LEVEL=DEBUG."
                )
            startup_flags: tuple[str, ...] = ("--build",)
            if self.image is not None and not self.offline:
                self.compose(
                    "pull",
                    "--policy",
                    "missing",
                    "orders-db",
                    "payments-db",
                    "kafka",
                    timeout=300,
                )
            if self.image is not None:
                startup_flags = PREBUILT_FLAGS
            startup_started = monotonic()
            self.compose(
                "up",
                *startup_flags,
                "-d",
                "--wait",
                "--wait-timeout",
                "60",
                timeout=600,
            )
            startup_ms = elapsed_ms(startup_started)
            self.api = f"http://{self.compose('port', 'order-service', '8000')}"
            order_container = self.compose("ps", "-q", "order-service")
            api_help = (
                f"Локальная схема OpenAPI доступна по адресу {self.api}/openapi.json."
                if self.offline
                else f"Swagger UI доступен по адресу {self.api}/docs."
            )
            self.pause(
                f"{api_help} Проверим HTTP API и обработаем заказ при работающей Kafka."
            )
            self.show_api()
            initial_offsets = self.offsets()
            normal = self.new_order()
            terminal = self.wait_terminal(normal)
            normal_ms = elapsed_ms(normal.started_at)
            outbox, kafka, normal_offsets = self.wait_delivery(
                normal, terminal, initial_offsets
            )
            self.show(
                "PostgreSQL и подтверждённая позиция Kafka", outbox=outbox, kafka=kafka
            )
            self.show_logs(normal)
            emit(
                stage="normal",
                post_status=201,
                initial_status="pending_payment",
                get_status=200,
                startup_ms=startup_ms,
                post_ms=normal.post_ms,
                post_to_terminal_ms=normal_ms,
                outbox=outbox,
                kafka=kafka,
            )

            self.pause(
                "Остановим Kafka и создадим ещё один заказ через тот же HTTP API."
            )
            self.compose("stop", "kafka")
            if not self.compose("ps", "--status", "exited", "-q", "kafka"):
                raise RuntimeError("Kafka is still running")
            readiness, body = request(self.api, "/ready")
            self.show("Ответ GET /ready", http_status=readiness, body=body)
            outage = self.new_order()
            pending = self.outbox(outage)
            if (
                readiness != 200
                or pending["status"] != "pending_payment"
                or pending["published_at"] is not None
                or pending["correlation_id"] != outage.correlation_id
            ):
                raise RuntimeError(
                    "Expected readiness and a committed order with unpublished outbox"
                )
            self.show(
                "PostgreSQL сохранил заказ и outbox при остановленной Kafka",
                outbox=pending,
            )
            if self.interactive:
                deadline = monotonic() + POLL_TIMEOUT
                while pending["attempts"] == 0 and monotonic() < deadline:
                    sleep(POLL_INTERVAL)
                    pending = self.outbox(outage)
                if pending["attempts"] == 0:
                    raise TimeoutError(
                        "В PostgreSQL нет подтверждения повторной попытки доставки."
                    )
            self.show_logs(outage)
            emit(
                stage="broker_stopped",
                readiness_status=readiness,
                post_status=201,
                post_ms=outage.post_ms,
                outbox=pending,
            )

            self.pause(
                "Запустим Kafka и проследим доставку события для того же заказа."
            )
            recovery_started = monotonic()
            recovery_flags = PREBUILT_FLAGS if self.offline else ()
            self.compose(
                "up",
                *recovery_flags,
                "-d",
                "--wait",
                "--wait-timeout",
                "60",
                "kafka",
                timeout=90,
            )
            terminal = self.wait_terminal(outage, timeout=RECOVERY_TIMEOUT)
            recovery_ms = elapsed_ms(recovery_started)
            if order_container != self.compose("ps", "-q", "order-service"):
                raise RuntimeError(
                    "Order Service container changed during broker recovery"
                )
            outbox, kafka, _ = self.wait_delivery(outage, terminal, normal_offsets)
            if outbox["event_id"] != pending["event_id"]:
                raise RuntimeError("The event_id changed")
            self.show(
                "PostgreSQL после восстановления и подтверждённая позиция Kafka",
                outbox=outbox,
                kafka=kafka,
            )
            self.show_logs(outage)
            emit(
                stage="recovered",
                get_status=200,
                restart_to_terminal_ms=recovery_ms,
                order_container_recreated=False,
                outbox=outbox,
                kafka=kafka,
            )
            self.pause(
                "Обработка завершена. Стенд демо будет удалён после продолжения."
            )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--interactive",
        action="store_true",
        help="показать этапы с паузами и DEBUG-логами",
    )
    parser.add_argument("--image", help="использовать локально доступный готовый образ")
    parser.add_argument(
        "--offline",
        action="store_true",
        help="запустить демо без скачивания и сборки образов",
    )
    args = parser.parse_args()
    try:
        Demo(interactive=args.interactive, image=args.image, offline=args.offline).run()
    except OfflinePreparationError as error:
        raise SystemExit(str(error)) from None
    except KeyboardInterrupt:
        raise SystemExit(130) from None
