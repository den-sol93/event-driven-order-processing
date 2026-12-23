"""Проверки конфигурации PostgreSQL и безопасной инициализации секретов."""

import logging
import os
import stat
import sys
from pathlib import Path
from secrets import token_urlsafe
from unittest.mock import Mock

import pytest
from sqlalchemy import URL, make_url

from service_runtime import secrets
from service_runtime.database import database_url
from service_runtime.http import JsonLogFormatter


def test_initialize_secrets_creates_six_distinct_files(tmp_path: Path) -> None:
    directory = tmp_path / ".secrets"
    paths = secrets.initialize_secrets(directory)
    passwords = {name: secrets.read_secret(Path(path)) for name, path in paths.items()}
    assert set(paths) == {
        f"{database}_{role}_SECRET_FILE"
        for database in ("ORDERS", "PAYMENTS")
        for role in ("DB", "MIGRATOR", "RUNTIME")
    }
    assert len(set(passwords.values())) == 6
    assert all(len(value) >= 32 for value in passwords.values())
    assert secrets.initialize_secrets(directory) == paths
    assert all(
        secrets.read_secret(Path(path)) == passwords[name]
        for name, path in paths.items()
    )
    if os.name == "posix":
        assert stat.S_IMODE(directory.stat().st_mode) == 0o700
        assert all(
            stat.S_IMODE(Path(path).stat().st_mode) == 0o644 for path in paths.values()
        )


def test_initialize_rejects_public_directory_before_creating_secrets(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    directory = tmp_path / "existing"
    directory.mkdir()
    if os.name == "posix":
        directory.chmod(0o755)
    original = directory.stat()
    # Windows сообщает POSIX-биты через stat, но не предоставляет geteuid.
    monkeypatch.setattr(secrets, "_effective_uid", lambda: original.st_uid)
    with pytest.raises(secrets.SecretError, match="каталог секретов.*0700"):
        secrets.initialize_secrets(directory)
    assert directory.stat().st_mode == original.st_mode
    assert list(directory.iterdir()) == []


def test_initialize_rejects_directory_owned_by_another_user(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(secrets, "_effective_uid", lambda: tmp_path.stat().st_uid + 1)
    with pytest.raises(secrets.SecretError, match="принадлежать текущему пользователю"):
        secrets.initialize_secrets(tmp_path)
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize("target_exists", [True, False])
def test_initialize_rejects_file_symlink_before_creating_any_secret(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, target_exists: bool
) -> None:
    directory = tmp_path / "secrets"
    directory.mkdir(mode=0o700)
    target = tmp_path / "target"
    if target_exists:
        target.write_bytes(b"test-fixture")
    link = directory / "payments-db-password"
    try:
        link.symlink_to(target)
    except OSError:
        if os.name != "nt":
            raise
        # Windows может запрещать создание ссылок текущей учетной записи.
        original_is_symlink = Path.is_symlink
        monkeypatch.setattr(
            Path, "is_symlink", lambda path: path == link or original_is_symlink(path)
        )
    with pytest.raises(secrets.SecretError, match="символические ссылки запрещены"):
        secrets.initialize_secrets(directory)
    assert not (directory / "orders-db-password").exists()
    if target_exists:
        assert target.read_bytes() == b"test-fixture"
    else:
        assert not target.exists()


def test_initialize_preserves_existing_secret_and_retries_collision(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    existing = tmp_path / "orders-db-password"
    password = token_urlsafe(32)
    replacement = token_urlsafe(32)
    existing.write_text(password, encoding="utf-8")
    generator = Mock(
        side_effect=[password, replacement, *(token_urlsafe(32) for _ in range(4))]
    )
    monkeypatch.setattr(secrets, "token_urlsafe", generator)
    paths = secrets.initialize_secrets(tmp_path)
    assert generator.call_count == 6
    assert secrets.read_secret(existing) == password
    assert (
        secrets.read_secret(Path(paths["ORDERS_MIGRATOR_SECRET_FILE"])) == replacement
    )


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
