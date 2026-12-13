"""Проверки конфигурации PostgreSQL и безопасной инициализации секретов."""

import logging
import sys
from pathlib import Path
from secrets import token_urlsafe
from unittest.mock import Mock

import pytest
from sqlalchemy import URL, make_url

from service_runtime import secrets
from service_runtime.database import database_url
from service_runtime.http import JsonLogFormatter


def test_initialize_secrets_creates_two_distinct_files(tmp_path: Path) -> None:
    directory = tmp_path / ".secrets"
    paths = secrets.initialize_secrets(directory)
    passwords = {name: secrets.read_secret(Path(path)) for name, path in paths.items()}
    assert set(paths) == {"ORDERS_DB_SECRET_FILE", "PAYMENTS_DB_SECRET_FILE"}
    assert len(set(passwords.values())) == 2
    assert all(len(value) >= 32 for value in passwords.values())
    assert secrets.initialize_secrets(directory) == paths
    assert all(
        secrets.read_secret(Path(path)) == passwords[name]
        for name, path in paths.items()
    )


def test_initialize_preserves_existing_secret_and_retries_collision(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    existing = tmp_path / "orders-db-password"
    password = token_urlsafe(32)
    replacement = token_urlsafe(32)
    existing.write_text(password, encoding="utf-8")
    generator = Mock(side_effect=[password, replacement])
    monkeypatch.setattr(secrets, "token_urlsafe", generator)
    paths = secrets.initialize_secrets(tmp_path)
    assert generator.call_count == 2
    assert secrets.read_secret(existing) == password
    assert secrets.read_secret(Path(paths["PAYMENTS_DB_SECRET_FILE"])) == replacement


def test_initialize_rejects_shared_secret(tmp_path: Path) -> None:
    password = token_urlsafe(32)
    for filename in secrets.SECRET_FILES.values():
        (tmp_path / filename).write_text(password, encoding="utf-8")
    with pytest.raises(secrets.SecretError, match="должны различаться"):
        secrets.initialize_secrets(tmp_path)


@pytest.mark.parametrize("data", [b"", b"   \n", b"a\nb", b"secret\x00", b"\xe2\x82"])
def test_initialize_reports_invalid_file_without_replacing_it(
    tmp_path: Path, data: bytes
) -> None:
    file = tmp_path / "orders-db-password"
    file.write_bytes(data)
    with pytest.raises(secrets.SecretError, match="orders-db-password"):
        secrets.initialize_secrets(tmp_path)
    assert file.read_bytes() == data
    assert not (tmp_path / "payments-db-password").exists()


def test_database_url_uses_secret_with_special_characters(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    password = token_urlsafe(32) + " @:/?#[]%$!'\"\\ "
    file = tmp_path / "orders-db-password"
    file.write_bytes(f"{password}\n".encode())
    monkeypatch.setenv("ORDERS_DATABASE_URL", "postgresql+psycopg://orders@host/orders")
    monkeypatch.setenv("ORDERS_DATABASE_PASSWORD_FILE", str(file))
    result = database_url("orders")
    assert result.password == password
    assert result.host == "host"
    assert make_url(result.render_as_string(hide_password=False)) == result
    assert password not in str(result)


def test_database_url_supports_existing_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    url = URL.create(
        "postgresql+psycopg", password=token_urlsafe(32), username="orders"
    )
    monkeypatch.setenv("ORDERS_DATABASE_URL", url.render_as_string(hide_password=False))
    monkeypatch.delenv("ORDERS_DATABASE_PASSWORD_FILE", raising=False)
    assert database_url("orders") == url


@pytest.mark.parametrize("present", [False, True])
def test_database_url_rejects_missing_or_empty_secret(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, present: bool
) -> None:
    file = tmp_path / "payments-db-password"
    if present:
        file.touch()
    monkeypatch.setenv(
        "PAYMENTS_DATABASE_URL", "postgresql+psycopg://payments@host/payments"
    )
    monkeypatch.setenv("PAYMENTS_DATABASE_PASSWORD_FILE", str(file))
    expected = secrets.SecretError if present else secrets.SecretMissing
    with pytest.raises(expected, match="секрет.*пуст|отсутствует"):
        database_url("payments")


def test_invalid_database_url_and_json_traceback_omit_credentials(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    password = token_urlsafe(32)
    monkeypatch.setenv(
        "PAYMENTS_DATABASE_URL",
        f"postgresql://payments:{password}@host:{password}/payments",
    )
    try:
        database_url("payments")
    except ValueError as error:
        assert password not in str(error)
        assert error.__suppress_context__
        record = logging.LogRecord(
            "payment_service.service",
            logging.ERROR,
            "",
            0,
            "Payment database unavailable",
            (),
            sys.exc_info(),
        )
    else:
        pytest.fail("Некорректный URL базы данных принят")
    line = JsonLogFormatter("payment-service").format(record)
    assert password not in line
    assert '"traceback"' in line
