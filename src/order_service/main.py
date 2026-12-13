"""Консольная точка входа Order Service."""

import os

from order_service.http import create_app
from service_runtime.database import database_url
from service_runtime.http import serve


def main() -> None:
    app = create_app(
        database_url("orders"),
        os.environ.get("KAFKA_BOOTSTRAP_SERVERS"),
    )
    serve(app, "order-service", os.environ.get("SERVICE_HOST", "127.0.0.1"), 8000)
