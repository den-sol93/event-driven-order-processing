"""Настройки подключения к PostgreSQL для сервисов и миграций."""

import os
from pathlib import Path
from typing import Literal

from sqlalchemy import URL, make_url
from sqlalchemy.exc import ArgumentError

from service_runtime.secrets import read_secret

type DatabaseRole = Literal["orders", "payments"]


def database_url(role: DatabaseRole) -> URL:
    prefix = role.upper()
    name = f"{prefix}_DATABASE_URL"
    try:
        url = make_url(os.environ[name])
    except ArgumentError, ValueError:
        raise ValueError(f"{name} содержит некорректный URL базы данных") from None
    secret_file = os.environ.get(f"{prefix}_DATABASE_PASSWORD_FILE")
    if secret_file is None:
        return url
    return url.set(password=read_secret(Path(secret_file)))
