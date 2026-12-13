"""Применение миграций Alembic к базе платежей."""

from alembic import context
from sqlalchemy import create_engine
from sqlalchemy.pool import NullPool

from payment_service.persistence import metadata
from service_runtime.database import database_url

url = database_url("payments")

if context.is_offline_mode():
    context.configure(url=url, target_metadata=metadata, literal_binds=True)
    with context.begin_transaction():
        context.run_migrations()
else:
    engine = create_engine(
        url,
        poolclass=NullPool,
        connect_args={"connect_timeout": 5},
        hide_parameters=True,
    )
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
