# Руководство разработчика

## Установка и проверки

Из корня проекта в PowerShell 7 или Linux установи Python из `.python-version` и зависимости из `uv.lock`.

```text
uv python install
uv sync --locked
uv lock --check
uv run --no-sync --offline --no-python-downloads python scripts/verify.py
```

Скрипт запускает Ruff check, Ruff format, строгий mypy и pytest. Порог для всех пакетов в `src/` — 100% строк и ветвлений. GitHub Actions выполняет эти проверки на Windows и Ubuntu.

Для интеграционных проверок запусти Docker Engine в режиме Linux-контейнеров. Тесты выделяют собственные Compose-проекты и освобождают их после завершения. GitHub Actions запускает этот набор на Ubuntu.

```text
uv run --no-sync --offline --no-python-downloads python -m pytest -q integration_tests
```

## Запуск Python-процессов с хоста

Используй этот вариант, когда нужен локальный отладчик. Запусти только инфраструктуру и создай топики.

```text
docker compose up -d --wait orders-db payments-db kafka
docker compose run --rm kafka-init
```

Задай в окружении `ORDERS_DATABASE_URL=postgresql+psycopg://orders:orders@127.0.0.1:25432/orders`, `PAYMENTS_DATABASE_URL=postgresql+psycopg://payments:payments@127.0.0.1:25433/payments` и `KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:19092`. Примени миграции из корня проекта.

```text
uv run --no-sync alembic -c migrations/order/alembic.ini upgrade head
uv run --no-sync alembic -c migrations/payment/alembic.ini upgrade head
```

В отдельных терминалах с тем же окружением запусти `uv run --no-sync order-service` и `uv run --no-sync payment-service`. Для запуска Order Service в режиме только HTTP достаточно Orders DB, её миграции и `ORDERS_DATABASE_URL`. Переменную `KAFKA_BOOTSTRAP_SERVERS` в этом режиме оставь незаданной.

## Aider с локальной Qwen

Укажи в `ORDER_PROJECT_AI_DIR` путь к каталогу вне репозитория. Храни в нём профиль проекта и параметры модели, туда же направь `input-history-file` и `chat-history-file`. Для основной и слабой моделей используй `ollama_chat/qwen-dev-p0:latest`, для формата правок — `diff`. Настройки `auto-commits: false`, `dirty-commits: false` и `analytics: false` отключают автокоммиты и аналитику.

Пример запуска из корня проекта в PowerShell 7

```powershell
$env:PYTHONUTF8 = '1'
aider --config (Join-Path $env:ORDER_PROJECT_AI_DIR 'aider-order.conf.yml') --model-settings-file (Join-Path $env:ORDER_PROJECT_AI_DIR 'aider-qwen-settings.yml') --read AGENTS.md
```

Передай на редактирование только файлы текущей подзадачи. Для тестовой команды профиля используй `uv run --no-sync --offline --no-python-downloads python scripts/verify.py`. Проверь предложенный diff и фактические результаты проверок.
