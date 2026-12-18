"""Чтение паролей PostgreSQL и инициализация локальных файлов секретов."""

import os
from pathlib import Path
from secrets import token_urlsafe
from typing import Callable

SECRET_FILES = {
    "ORDERS_DB_SECRET_FILE": "orders-db-password",
    "ORDERS_MIGRATOR_SECRET_FILE": "orders-migrator-password",
    "ORDERS_RUNTIME_SECRET_FILE": "orders-runtime-password",
    "PAYMENTS_DB_SECRET_FILE": "payments-db-password",
    "PAYMENTS_MIGRATOR_SECRET_FILE": "payments-migrator-password",
    "PAYMENTS_RUNTIME_SECRET_FILE": "payments-runtime-password",
}
_effective_uid: Callable[[], int | None] = getattr(os, "geteuid", lambda: None)


class SecretError(ValueError):
    """Файл секрета не удалось использовать."""


class SecretMissing(SecretError):
    """Файл секрета отсутствует."""


def read_secret(path: Path) -> str:
    try:
        password = path.read_bytes().decode("utf-8").removesuffix("\n")
    except FileNotFoundError:
        raise SecretMissing("файл секрета отсутствует") from None
    except OSError, UnicodeError:
        raise SecretError(
            "файл секрета недоступен или имеет неверную кодировку"
        ) from None
    if not password.strip() or not password.isprintable():
        raise SecretError("секрет пуст или содержит управляющие символы")
    return password


def _check_directory(info: os.stat_result) -> None:
    uid = _effective_uid()
    if uid is not None and (info.st_uid != uid or info.st_mode & 0o077):
        raise SecretError(
            "каталог секретов должен принадлежать текущему пользователю "
            "и быть закрыт для группы и остальных (например, режим 0700)"
        )


def initialize_secrets(directory: Path) -> dict[str, str]:
    directory = directory.resolve()
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    _check_directory(directory.stat())
    paths = {name: directory / filename for name, filename in SECRET_FILES.items()}
    existing = set()
    missing = []
    for path in paths.values():
        if path.is_symlink():
            raise SecretError(f"{path.name} — символические ссылки запрещены")
        try:
            password = read_secret(path)
        except SecretMissing:
            missing.append(path)
        except SecretError as error:
            raise SecretError(f"{path.name} — {error}") from None
        else:
            if password in existing:
                raise SecretError("пароли ролей PostgreSQL должны различаться")
            existing.add(password)

    for path in missing:
        password = token_urlsafe(32)
        while password in existing:
            password = token_urlsafe(32)
        with path.open("x", encoding="utf-8", newline="\n") as file:
            file.write(password)
            # Каталог закрыт на хосте, примонтированный файл доступен UID сервиса.
            os.fchmod(file.fileno(), 0o644)
        existing.add(password)
    return {name: str(path) for name, path in paths.items()}
