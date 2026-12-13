"""Чтение паролей PostgreSQL и инициализация локальных файлов секретов."""

from pathlib import Path
from secrets import token_urlsafe

SECRET_FILES = {
    "ORDERS_DB_SECRET_FILE": "orders-db-password",
    "PAYMENTS_DB_SECRET_FILE": "payments-db-password",
}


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


def initialize_secrets(directory: Path) -> dict[str, str]:
    directory = directory.resolve()
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    paths = {name: directory / filename for name, filename in SECRET_FILES.items()}
    existing = set()
    missing = []
    for path in paths.values():
        try:
            password = read_secret(path)
        except SecretMissing:
            missing.append(path)
        except SecretError as error:
            raise SecretError(f"{path.name} — {error}") from None
        else:
            if password in existing:
                raise SecretError("пароли Orders DB и Payments DB должны различаться")
            existing.add(password)

    for path in missing:
        password = token_urlsafe(32)
        while password in existing:
            password = token_urlsafe(32)
        with path.open("x", encoding="utf-8", newline="\n") as file:
            file.write(password)
        # Родительский каталог закрыт на хосте, примонтированный файл доступен UID сервиса.
        path.chmod(0o644)
        existing.add(password)
    return {name: str(path) for name, path in paths.items()}
