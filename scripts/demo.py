"""Показать обработку заказа и восстановление после остановки Kafka."""

import json
import os
import subprocess
from dataclasses import dataclass
from pathlib import Path
from time import monotonic, sleep
from typing import Any, cast
from urllib.request import ProxyHandler, Request, build_opener
from uuid import UUID, uuid4

TOPIC = "orders.events.v1"
GROUP = "payment-service.v1"
ORDER_API = "http://127.0.0.1:8000"
KAFKA_BIN = "/opt/kafka/bin"
POLL_INTERVAL = 0.25
POLL_TIMEOUT = 30


@dataclass(frozen=True)
class Order:
    id: str
    correlation_id: str
    post_ms: int
    started_at: float


def json_object(raw: str | bytes) -> dict[str, Any]:
    result = json.loads(raw)
    if not isinstance(result, dict):
        raise ValueError("Expected a JSON object")
    return cast(dict[str, Any], result)


def elapsed_ms(started_at: float) -> int:
    return round((monotonic() - started_at) * 1000)


def emit(**fields: object) -> None:
    print(json.dumps(fields, ensure_ascii=False), flush=True)


def request(path: str, *, data: bytes | None = None) -> tuple[int, dict[str, Any]]:
    headers = {"Content-Type": "application/json"} if data is not None else {}
    opener = build_opener(ProxyHandler({}))
    with opener.open(Request(f"{ORDER_API}{path}", data, headers), timeout=5) as reply:
        return reply.status, json_object(reply.read())


def new_order() -> Order:
    started_at = monotonic()
    status, order = request("/orders", data=b'{"amount_minor":1250,"currency":"RUB"}')
    post_ms = elapsed_ms(started_at)
    if status != 201 or order["status"] != "pending_payment":
        raise RuntimeError("Expected HTTP 201 and pending_payment from POST /orders")
    return Order(
        str(UUID(order["order_id"])),
        str(UUID(order["correlation_id"])),
        post_ms,
        started_at,
    )


def wait_terminal(order: Order) -> dict[str, Any]:
    deadline = monotonic() + POLL_TIMEOUT
    while monotonic() < deadline:
        status, current = request(f"/orders/{order.id}")
        if status != 200:
            raise RuntimeError("Expected HTTP 200 from GET /orders")
        if current["status"] in {"paid", "payment_failed"}:
            return current
        sleep(POLL_INTERVAL)
    raise TimeoutError(f"Order {order.id} did not reach a terminal status")


class Demo:
    def __init__(self) -> None:
        self.project = f"mvp110-demo-{uuid4().hex[:12]}"
        # Значения примера перекрывают настройки вызывающей оболочки только для Compose.
        self.settings = os.environ.copy()
        for line in Path(".env.example").read_text(encoding="utf-8").splitlines():
            if line and not line.startswith("#"):
                name, value = line.split("=", 1)
                self.settings[name] = value

    def compose(self, *args: str, timeout: int = 30) -> str:
        command = [
            "docker",
            "compose",
            "--file",
            "compose.yaml",
            "--env-file",
            ".env.example",
            "--project-name",
            self.project,
            *args,
        ]
        result = subprocess.run(
            command,
            env=self.settings,
            capture_output=True,
            encoding="utf-8",
            check=False,
            timeout=timeout,
        )
        if result.returncode:
            raise RuntimeError(
                f"Docker Compose command failed: {' '.join(args)}\n{result.stderr}"
            )
        return result.stdout.strip()

    def outbox(self, order: Order) -> dict[str, Any]:
        query = f"""
SELECT json_build_object(
    'order_id', o.id, 'correlation_id', o.correlation_id, 'status', o.status,
    'event_id', b.event_id, 'topic', b.topic, 'published_at', b.published_at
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

    def check_record(self, partition: int, offset: int, outbox: dict[str, Any]) -> None:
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
        event = json_object(payload)
        if (
            offset_field != f"Offset:{offset}"
            or key != outbox["order_id"]
            or event["event_type"] != "order.created"
            or outbox["topic"] != TOPIC
            or any(
                event[field] != outbox[field]
                for field in ("order_id", "event_id", "correlation_id")
            )
        ):
            raise RuntimeError("Kafka, PostgreSQL and HTTP refer to different data")

    def wait_delivery(
        self, order: Order, terminal: dict[str, Any], previous: dict[int, int]
    ) -> tuple[dict[str, Any], dict[str, object], dict[int, int]]:
        deadline = monotonic() + POLL_TIMEOUT
        while monotonic() < deadline:
            outbox = self.outbox(order)
            current = self.offsets()
            advanced = [
                partition
                for partition, position in current.items()
                if position > previous.get(partition, 0)
            ]
            if len(advanced) > 1:
                raise RuntimeError("More than one partition advanced on the demo topic")
            if outbox["published_at"] and advanced:
                partition = advanced[0]
                offset = current[partition] - 1
                self.check_record(partition, offset, outbox)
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
                    "record_offset": offset,
                    "committed_before": previous.get(partition),
                    "committed_after": current[partition],
                }
                return outbox, kafka, current
            sleep(POLL_INTERVAL)
        raise TimeoutError(
            f"No publication and committed offset found for order {order.id}"
        )

    def run(self) -> None:
        try:
            self.compose(
                "up", "--build", "-d", "--wait", "--wait-timeout", "60", timeout=600
            )
            order_container = self.compose("ps", "-q", "order-service")
            initial_offsets = self.offsets()
            normal = new_order()
            terminal = wait_terminal(normal)
            normal_ms = elapsed_ms(normal.started_at)
            outbox, kafka, normal_offsets = self.wait_delivery(
                normal, terminal, initial_offsets
            )
            emit(
                stage="normal",
                post_status=201,
                initial_status="pending_payment",
                get_status=200,
                post_ms=normal.post_ms,
                post_to_terminal_ms=normal_ms,
                outbox=outbox,
                kafka=kafka,
            )

            self.compose("stop", "kafka")
            if not self.compose("ps", "--status", "exited", "-q", "kafka"):
                raise RuntimeError("Kafka is still running")
            readiness, _ = request("/ready")
            outage = new_order()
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
            emit(
                stage="broker_stopped",
                readiness_status=readiness,
                post_status=201,
                post_ms=outage.post_ms,
                outbox=pending,
            )

            recovery_started = monotonic()
            self.compose(
                "up", "-d", "--wait", "--wait-timeout", "60", "kafka", timeout=90
            )
            terminal = wait_terminal(outage)
            recovery_ms = elapsed_ms(recovery_started)
            if order_container != self.compose("ps", "-q", "order-service"):
                raise RuntimeError(
                    "Order Service container changed during broker recovery"
                )
            outbox, kafka, _ = self.wait_delivery(outage, terminal, normal_offsets)
            if outbox["event_id"] != pending["event_id"]:
                raise RuntimeError("The event_id changed")
            emit(
                stage="recovered",
                get_status=200,
                restart_to_terminal_ms=recovery_ms,
                order_container_recreated=False,
                outbox=outbox,
                kafka=kafka,
            )
        finally:
            self.compose("down", "--volumes", timeout=90)


if __name__ == "__main__":
    Demo().run()
