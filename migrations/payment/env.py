"""Run Alembic migrations against the payment database."""

from os import environ

from alembic import context
from sqlalchemy import create_engine
from sqlalchemy.pool import NullPool

from payment_service.persistence import metadata

url = environ["PAYMENTS_DATABASE_URL"]

if context.is_offline_mode():
    context.configure(url=url, target_metadata=metadata, literal_binds=True)
    with context.begin_transaction():
        context.run_migrations()
else:
    engine = create_engine(url, poolclass=NullPool, connect_args={"connect_timeout": 5})
    try:
        with engine.connect() as connection:
            context.configure(
                connection=connection,
                target_metadata=metadata,
                compare_server_default=True,
            )
            with context.begin_transaction():
                context.run_migrations()
    finally:
        engine.dispose()
