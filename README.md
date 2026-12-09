# Event-driven Order Processing System

Выпускной проект курса Python Developer Professional OTUS. Система принимает заказы, асинхронно имитирует оплату и возвращает итоговый статус. Проект исследует, как транзакции PostgreSQL, Transactional Outbox и Idempotent Consumer позволяют пережить недоступность Kafka и повторную доставку событий.

Стенд поднимает оба сервиса, две PostgreSQL и Kafka. [Дорожная карта](ROADMAP.md) описывает следующие этапы проекта.

## Как устроен MVP

1. Order Service принимает заказ по HTTP и сохраняет заказ и `order.created` одной транзакцией в своей PostgreSQL.
2. Publisher доставляет событие в Kafka. При временной недоступности брокера запись остаётся в outbox.
3. Payment Service обрабатывает событие, записывает результат симуляции и создаёт `payment.completed` или `payment.failed` в своей PostgreSQL.
4. Order Service получает результат и обновляет заказ. Оба потребителя подтверждают смещение после локального коммита, а повторные события распознают по `event_id`.

[Архитектура](ARCHITECTURE.md) · [Матрица отказов и восстановление](docs/recovery.md) · [Решения (ADR)](docs/adr/) · [Контракты событий v1](docs/event-contracts-v1.md) · [Текущее состояние](PROGRESS.md)

Для защиты подготовлены [конспект](docs/defense.md) и [сценарий демо с замерами](docs/demo.md).

## Запуск стенда

Для проверки из чистого checkout клонируй `main` из отдельного каталога. Потребуется доступ к репозиторию на чтение.

```text
git clone --branch main https://github.com/den-sol93/event-driven-order-processing.git
cd event-driven-order-processing
git status --short
```

Пустой вывод `git status --short` подтверждает чистый checkout.

Запусти Docker Engine в режиме Linux-контейнеров. Команда Compose из корня репозитория собирает образ, применяет миграции, создаёт топики и ждёт готовности обоих сервисов.

```text
docker compose up --build -d --wait
```

Order Service доступен на `http://127.0.0.1:8000`, Payment Service — на `http://127.0.0.1:8001`. У обоих `GET /health` проверяет живость, `GET /ready` проверяет готовность. Для Order Service достаточно Orders DB. Payment Service также требуется готовый consumer Kafka.

В Linux вызови `curl`, в PowerShell 7 используй `curl.exe`. Подставь `order_id` из ответа POST во второй запрос.

```text
curl -i --json '{"amount_minor":1250,"currency":"RUB"}' http://127.0.0.1:8000/orders
curl -i http://127.0.0.1:8000/orders/<order_id>
```

`POST /orders` возвращает `201` после коммита, включая `order_id`, `correlation_id`, сумму, валюту, статус `pending_payment` и время создания. Сумма задаётся целым числом от 1 до 2⁶³−1 в минимальных денежных единицах. Допустимые валюты — `RUB`, `USD` и `EUR`. Ошибки валидации возвращают `422`, неизвестный UUID — `404`. Симулятор выдаёт успех для чётного числового значения `order_id` и отказ `simulated_decline` для нечётного. Повторный GET покажет `paid` или `payment_failed`.

### Холодный старт без Kafka

Используй новое имя Compose-проекта. Если обычный стенд занимает порты, сначала освободи их командой `docker compose down`.

```text
docker compose -p mvp080-cold up -d --wait kafka
docker compose -p mvp080-cold stop kafka
docker compose -p mvp080-cold up --build -d --wait order-service
docker compose -p mvp080-cold ps --all
curl -i http://127.0.0.1:8000/ready
curl -i --json '{"amount_minor":1250,"currency":"RUB"}' http://127.0.0.1:8000/orders
```

В списке контейнеров `kafka` имеет статус `Exited`, `kafka-init` отсутствует. Ожидаемые ответы HTTP — `200` и `201`. Подставь UUID из ответа в оба запроса и проверь данные отдельным соединением `psql`. Заказ имеет статус `pending_payment`, `published_at` пуст.

```text
docker compose -p mvp080-cold exec -T orders-db psql -U orders -d orders -c "SELECT id, status FROM orders WHERE id = '<order_id>'"
docker compose -p mvp080-cold exec -T orders-db psql -U orders -d orders -c "SELECT event_id, topic, published_at FROM outbox WHERE order_id = '<order_id>'"
docker compose -p mvp080-cold up --build -d --wait payment-service
curl -i http://127.0.0.1:8000/orders/<order_id>
```

Последний запуск поднимет Kafka, инициализатор и Payment Service. Order Service продолжит работу в исходном контейнере. Повторяй GET для исходного заказа до `paid` или `payment_failed`. Для проверки публикации повтори запрос к outbox и проверь заполненное `published_at`.

### Остановка и логи

`docker compose stop order-service payment-service` подаёт SIGTERM обоим процессам. В логах видно завершение HTTP и фоновой работы. Ищи `order_id`, `event_id` и `correlation_id` в выводе `docker compose logs --no-log-prefix order-service payment-service`. Команда `docker compose down` удаляет контейнеры, данные сохраняются в именованных томах. Для холодного сценария добавляй `-p mvp080-cold` после `docker compose` в каждой из этих команд.

### Переменные окружения

Демонстрационные значения уже заданы в Compose. [Пример `.env`](.env.example) можно использовать как шаблон для `docker compose --env-file <файл> up --build -d --wait`.

| Переменные | Назначение |
|---|---|
| `ORDER_SERVICE_PORT`, `PAYMENT_SERVICE_PORT` | HTTP-порты хоста, по умолчанию `8000`, `8001` |
| `ORDERS_DB_PORT`, `PAYMENTS_DB_PORT`, `KAFKA_PORT` | Порты хоста для PostgreSQL и Kafka, по умолчанию `25432`, `25433`, `19092` |
| `ORDERS_DATABASE_URL`, `PAYMENTS_DATABASE_URL` | URL PostgreSQL сервиса и его миграции, внутри Compose используются `orders-db:5432` и `payments-db:5432` |
| `KAFKA_BOOTSTRAP_SERVERS` | Адрес брокера для сервисов, внутри сети Compose `kafka:29092`, с хоста `127.0.0.1:19092` |
| `SERVICE_HOST` | Адрес привязки HTTP внутри процесса. Compose задаёт `0.0.0.0`, локальный запуск по умолчанию использует `127.0.0.1` |

Compose публикует все порты только на loopback. Учётные данные в примере предназначены для локального стенда.

Команды локальной разработки, полной проверки и настройки Aider собраны в [руководстве разработчика](docs/development.md). Правила внесения изменений описаны в [AGENTS.md](AGENTS.md).
