FROM python:3.15.2-slim@sha256:08a4c22c92b79ec821a7ad49768480039ee5b7accac3955228e75366e30abc8e AS base

# Применяем доступные исправления безопасности Debian для затронутых пакетов.
RUN apt-get update \
    && apt-get install -y --no-install-recommends --only-upgrade \
        libc-bin libc6 libssl3t64 libzstd1 login.defs openssl openssl-provider-legacy passwd \
    && rm -rf /var/lib/apt/lists/*

FROM base AS build

WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 UV_PYTHON_DOWNLOADS=never
RUN pip install --no-cache-dir uv==0.13.10

COPY pyproject.toml uv.lock .python-version README.md ./
RUN uv sync --locked --no-dev --no-install-project
COPY src/ src/
COPY migrations/ migrations/
RUN uv sync --locked --no-dev --no-editable

FROM base

WORKDIR /app
# Инструменты сборки и их встроенные зависимости не нужны запущенным сервисам.
RUN python -m pip uninstall --yes pip
COPY --from=build /app/.venv /app/.venv
COPY migrations/ migrations/
COPY scripts/database_roles.py scripts/
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PATH="/app/.venv/bin:$PATH"
USER 10001:10001
EXPOSE 8000 8001
CMD ["order-service"]
