# Event-driven Order Processing System

Выпускной проект курса Python Developer Professional OTUS. Система принимает заказы, асинхронно имитирует оплату и возвращает итоговый статус. Проект исследует, как транзакции PostgreSQL, Transactional Outbox и Idempotent Consumer позволяют пережить недоступность Kafka и повторную доставку событий.

На текущем этапе готовы проектная документация, инструменты проверки, стенд PostgreSQL и Kafka, [контракты событий v1](docs/event-contracts-v1.md) и схемы обеих БД. API и обработчики появятся по [дорожной карте](ROADMAP.md).

## Как устроен MVP

1. Order Service принимает заказ по HTTP и сохраняет заказ и `order.created` одной транзакцией в своей PostgreSQL.
2. Publisher доставляет событие в Kafka. При временной недоступности брокера запись остаётся в outbox.
3. Payment Service обрабатывает событие, записывает результат симуляции и создаёт `payment.completed` или `payment.failed` в своей PostgreSQL.
4. Order Service получает результат и обновляет заказ. Оба потребителя подтверждают смещение после локального коммита, а повторные события распознают по `event_id`.

[Архитектура и сценарии отказов](ARCHITECTURE.md) · [Решения (ADR)](docs/adr/) · [Текущее состояние](PROGRESS.md) · [Правила разработки](AGENTS.md)

## Локальная настройка

Для базовых проверок нужны Git, uv и Python из `.python-version`. Команды одинаковы в PowerShell 7 и Linux. Для интеграционных проверок нужны Docker Engine с Linux-контейнерами и Docker Compose.

```text
uv python install
uv sync --locked
uv lock --check
uv run --no-sync --offline --no-python-downloads python scripts/verify.py
```

Скрипт запускает Ruff check, Ruff format, строгий mypy и pytest с покрытием. Для всех прикладных пакетов в `src/` требуется 100% строк и ветвлений. Тот же скрипт запускается в GitHub Actions.

### Инфраструктурный стенд

```text
docker compose up -d --wait
docker compose run --rm kafka-init
docker compose ps
docker compose down
```

Стенд публикует порты только на loopback. По умолчанию Orders DB доступна на порту 25432, Payments DB — 25433, Kafka — 19092. Порты можно задать переменными `ORDERS_DB_PORT`, `PAYMENTS_DB_PORT` и `KAFKA_PORT`. Учётные данные PostgreSQL заданы в Compose для локального стенда. Команда `down` сохраняет именованные тома.

Интеграционные тесты создают отдельный стенд через Testcontainers и удаляют его после завершения. Проверяются миграции, транзакции, восстановление пула PostgreSQL, топики, сообщения и групповое смещение Kafka после пересоздания контейнера.

```text
uv run --no-sync --offline --no-python-downloads python -m pytest -q integration_tests
```

### Миграции PostgreSQL

Задай `ORDERS_DATABASE_URL` и `PAYMENTS_DATABASE_URL` в окружении. Для каждого URL используй диалект `postgresql+psycopg` и укажи адрес своей PostgreSQL. Применяй обе цепочки из корня проекта после запуска контейнеров.

```text
uv run --no-sync alembic -c migrations/order/alembic.ini upgrade head
uv run --no-sync alembic -c migrations/payment/alembic.ini upgrade head
```

### Локальные настройки Aider и сервисов

Задай у себя `ORDER_PROJECT_AI_DIR` как путь к каталогу вне репозитория. Храни там отдельные конфигурацию проекта, параметры модели и историю Aider. Выставь `auto-commits: false`, `dirty-commits: false` и направь `input-history-file` и `chat-history-file` в этот каталог. Укажи `ollama_chat/qwen-dev-p0:latest` для основной и слабой моделей и `diff` для формата. Для тестовой команды используй локальный запуск `python scripts/verify.py` через `uv run --no-sync --offline --no-python-downloads`. Если существующий профиль содержит контекст другого проекта, создай отдельный профиль.

Пример запуска из PowerShell 7 для одной задачи:

```powershell
$env:PYTHONUTF8 = '1'
aider --config (Join-Path $env:ORDER_PROJECT_AI_DIR 'aider-order.conf.yml') --model-settings-file (Join-Path $env:ORDER_PROJECT_AI_DIR 'aider-qwen-settings.yml') --read AGENTS.md
```

Сервисы будут получать машинные параметры из переменных окружения. Для Compose можно будет передать внешний файл через `docker compose --env-file`. Публичный пример появится вместе с Compose и будет содержать только имена параметров и демонстрационные значения.

## Разработка

Создавай короткоживущую feature-ветку для задачи из дорожной карты. Указывай ID, фактические проверки и связанные ADR в PR. После подключения GitHub workflow запускает базовые проверки на Windows и Linux и интеграционные проверки стенда на Linux.
