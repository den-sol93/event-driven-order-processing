"""Console entry point for Order Service."""

import os

from sqlalchemy import make_url

from order_service.http import create_app
from service_runtime.http import serve


def main() -> None:
    app = create_app(
        make_url(os.environ["ORDERS_DATABASE_URL"]),
        os.environ.get("KAFKA_BOOTSTRAP_SERVERS"),
    )
    serve(app, "order-service", os.environ.get("SERVICE_HOST", "127.0.0.1"), 8000)
