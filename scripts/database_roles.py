"""Подготовить роли PostgreSQL либо применить миграции и права приложения."""

import argparse
from pathlib import Path
from typing import cast

import psycopg
from alembic import command
from alembic.config import Config
from alembic.util import CommandError
from psycopg import sql
from sqlalchemy import create_engine, inspect
from sqlalchemy.engine import Connection
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.pool import NullPool

from service_runtime.database import DatabaseRole, database_url
from service_runtime.secrets import read_secret

SCHEMA = "public"
SECRET_ROOT = Path("/run/secrets")
LOCK = "SELECT pg_advisory_xact_lock(150002)"
ORDER_COLUMNS = "id, correlation_id, amount_minor, currency, created_at, status"
PAYMENT_COLUMNS = "id, order_id, correlation_id, amount_minor, currency, status, reason_code, created_at"
OUTBOX_GRANTS = (
    "INSERT (event_id, order_id, topic, payload, created_at), "
    "SELECT (event_id, order_id, lease_token, lease_expires_at, topic, payload, "
    "attempts, next_attempt_at, published_at), "
    "UPDATE (lease_token, lease_expires_at, published_at, attempts, next_attempt_at)"
)
TABLE_GRANTS = {
    "orders": {
        "orders": f"SELECT ({ORDER_COLUMNS}), INSERT ({ORDER_COLUMNS}), UPDATE (status)"
    },
    "payments": {"payments": f"INSERT ({PAYMENT_COLUMNS}), SELECT (id, order_id)"},
}
COMMON_GRANTS = {
    "outbox": OUTBOX_GRANTS,
    "processed_events": "INSERT (consumer_name, event_id), SELECT (consumer_name, event_id)",
    "alembic_version": "",
}


def provision(database: DatabaseRole) -> None:
    url = database_url(database)
    migrator = f"{database}_migrator"
    runtime = f"{database}_runtime"
    passwords = {
        migrator: read_secret(SECRET_ROOT / f"{database}_migrator_password"),
        runtime: read_secret(SECRET_ROOT / f"{database}_runtime_password"),
    }
    if len({url.password, *passwords.values()}) != 3:
        raise ValueError("Пароли ролей PostgreSQL должны различаться")
    role_ids = sql.Identifier(migrator), sql.Identifier(runtime)
    roles = sql.SQL(", ").join(role_ids)
    with psycopg.connect(
        host=url.host,
        port=url.port,
        dbname=url.database,
        user=url.username,
        password=url.password,
        connect_timeout=5,
    ) as connection:
        if connection.execute("SELECT current_user, current_database()").fetchone() != (
            database,
            database,
        ):
            raise ValueError("Неожиданная база данных или роль bootstrap")
        connection.execute(LOCK)
        # Даже SCRAM-верификаторы не должны попадать в обычные журналы PostgreSQL.
        connection.execute("SET LOCAL log_statement = 'none'")
        connection.execute("SET LOCAL log_min_error_statement = 'panic'")
        connection.execute("SET LOCAL log_min_duration_statement = -1")
        connection.execute("SET LOCAL log_min_duration_sample = -1")
        connection.execute("SET LOCAL log_transaction_sample_rate = 0")
        connection.execute("SET LOCAL log_parameter_max_length = 0")
        connection.execute("SET LOCAL log_parameter_max_length_on_error = 0")
        memberships = connection.execute(
            "SELECT 1 FROM pg_auth_members AS membership "
            "JOIN pg_roles AS role ON role.oid = membership.member "
            "WHERE role.rolname = ANY(%s)",
            ([migrator, runtime],),
        ).fetchone()
        if memberships is not None:
            raise ValueError("Роли приложения не должны состоять в других ролях")
        for name, password in passwords.items():
            role = sql.Identifier(name)
            if (
                connection.execute(
                    "SELECT 1 FROM pg_roles WHERE rolname = %s", (name,)
                ).fetchone()
                is None
            ):
                connection.execute(sql.SQL("CREATE ROLE {}").format(role))
            verifier = connection.pgconn.encrypt_password(
                password.encode(), name.encode(), b"scram-sha-256"
            ).decode("ascii")
            connection.execute(
                sql.SQL(
                    "ALTER ROLE {} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE "
                    "NOINHERIT NOREPLICATION NOBYPASSRLS PASSWORD {}"
                ).format(role, sql.Literal(verifier))
            )
        db_id = sql.Identifier(database)
        connection.execute(
            sql.SQL("ALTER DATABASE {} OWNER TO {}").format(db_id, db_id)
        )
        connection.execute("ALTER SCHEMA public OWNER TO pg_database_owner")
        connection.execute(
            "REVOKE CONNECT, TEMPORARY ON DATABASE postgres, template0, template1 FROM PUBLIC"
        )
        connection.execute(
            sql.SQL("REVOKE ALL ON DATABASE {} FROM PUBLIC, {}").format(db_id, roles)
        )
        connection.execute(
            sql.SQL("GRANT CONNECT ON DATABASE {} TO {}").format(db_id, roles)
        )
        connection.execute(
            sql.SQL("REVOKE ALL ON SCHEMA public FROM PUBLIC, {}").format(roles)
        )
        connection.execute(
            sql.SQL("GRANT USAGE, CREATE ON SCHEMA public TO {}").format(role_ids[0])
        )
        connection.execute(
            sql.SQL("GRANT USAGE ON SCHEMA public TO {}").format(role_ids[1])
        )
        # Ранее созданные таблицы остаются на месте, меняется только владелец.
        for table in TABLE_GRANTS[database] | COMMON_GRANTS:
            connection.execute(
                sql.SQL("ALTER TABLE IF EXISTS {} OWNER TO {}").format(
                    sql.Identifier(SCHEMA, table), role_ids[0]
                )
            )


def grant_runtime(connection: Connection, database: DatabaseRole) -> None:
    runtime = sql.Identifier(f"{database}_runtime")
    catalogs = inspect(connection)
    for table, privileges in (TABLE_GRANTS[database] | COMMON_GRANTS).items():
        relation = sql.Identifier(SCHEMA, table)
        columns = sql.SQL(", ").join(
            sql.Identifier(column["name"])
            for column in catalogs.get_columns(table, schema=SCHEMA)
        )
        for statement in (
            sql.SQL("REVOKE ALL ON TABLE {} FROM PUBLIC, {}").format(relation, runtime),
            sql.SQL("REVOKE ALL ({}) ON TABLE {} FROM PUBLIC, {}").format(
                columns, relation, runtime
            ),
        ):
            connection.exec_driver_sql(statement.as_string())
        if privileges:
            connection.exec_driver_sql(
                sql.SQL("GRANT {} ON TABLE {} TO {}")
                .format(sql.SQL(privileges), relation, runtime)
                .as_string()
            )


def migrate(database: DatabaseRole) -> None:
    url = database_url(database)
    config = Config(f"migrations/{database.removesuffix('s')}/alembic.ini")
    engine = create_engine(
        url,
        poolclass=NullPool,
        connect_args={"connect_timeout": 5},
        hide_parameters=True,
    )
    try:
        with engine.begin() as connection:
            identity = connection.exec_driver_sql(
                "SELECT current_user, current_database(), rolsuper "
                "FROM pg_roles WHERE rolname = current_user"
            ).one()
            if identity != (f"{database}_migrator", database, False):
                raise ValueError("Для миграции требуется штатная роль migrator")
            connection.exec_driver_sql(LOCK)
            config.attributes["connection"] = connection
            command.upgrade(config, "head")
            grant_runtime(connection, database)
    finally:
        engine.dispose()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("provision", "migrate"))
    parser.add_argument("database", choices=("orders", "payments"))
    args = parser.parse_args()
    database = cast(DatabaseRole, args.database)
    operation = provision if args.action == "provision" else migrate
    try:
        operation(database)
    except (
        psycopg.Error,
        SQLAlchemyError,
        CommandError,
        OSError,
        ValueError,
        KeyError,
    ) as error:
        code = getattr(getattr(error, "orig", error), "sqlstate", None)
        code = code or type(error).__name__
        raise SystemExit(
            f"Операция {args.action} для {database} завершилась ошибкой PostgreSQL ({code})"
        ) from None
    print(f"Операция {args.action} для {database} завершена.")


if __name__ == "__main__":
    main()
