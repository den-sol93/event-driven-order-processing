"""Проверки итоговой конфигурации локального и готового образа."""

import json
import os
import subprocess

import pytest
from conftest import ROOT

APP_SERVICES = (
    "order-service",
    "payment-service",
    "order-migrate",
    "payment-migrate",
    "order-provision",
    "payment-provision",
)
READY_IMAGE = "ghcr.io/den-sol93/event-driven-order-processing:compose-test"


@pytest.mark.parametrize(
    ("overlays", "prebuilt"),
    [
        ((), False),
        (("compose.image.yaml",), True),
        (("compose.demo.yaml", "compose.image.yaml"), True),
    ],
)
def test_compose_build_and_image_are_mutually_exclusive(
    overlays: tuple[str, ...], prebuilt: bool
) -> None:
    executable = os.environ.get("COMPOSE_CONFIG_EXECUTABLE")
    command = [executable] if executable else ["docker", "compose"]
    for file in ("compose.yaml", *overlays):
        command.extend(("-f", file))
    result = subprocess.run(
        [*command, "--env-file", ".env.example", "config", "--format", "json"],
        cwd=ROOT,
        env={**os.environ, "ORDER_PROCESSING_IMAGE": READY_IMAGE},
        capture_output=True,
        text=True,
        check=True,
        timeout=30,
    )
    services = json.loads(result.stdout)["services"]
    for name in APP_SERVICES:
        service = services[name]
        if prebuilt:
            assert service["image"] == READY_IMAGE
            assert "build" not in service
        else:
            assert service["build"]["context"]
            assert "image" not in service
