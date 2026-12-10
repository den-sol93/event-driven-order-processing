# Event-driven Order Processing System

Система принимает заказы, асинхронно имитирует оплату и возвращает итоговый статус.
Проект исследует, как транзакции PostgreSQL, Transactional Outbox и Idempotent Consumer позволяют пережить недоступность
Kafka и повторную доставку событий.

Стенд поднимает оба сервиса, две базы PostgreSQL и Kafka.

## Как устроен MVP

1. Order Service принимает заказ по HTTP и сохраняет заказ и `order.created` одной транзакцией в своей PostgreSQL.
2. Publisher доставляет событие в Kafka. При временной недоступности брокера запись остается в outbox.
3. Payment Service обрабатывает событие, записывает результат симуляции и создает `payment.completed` или `payment.failed` в своей PostgreSQL.
4. Order Service получает результат и обновляет заказ. Оба потребителя подтверждают смещение после локального коммита, а повторные события распознают по `event_id`.

## Запуск стенда

Для проверки из чистого checkout - клонировать `main` из отдельного каталога.

```text
git clone --branch main https://github.com/den-sol93/event-driven-order-processing.git
cd event-driven-order-processing
git status --short
```

Пустой вывод `git status --short` - подтверждает чистый checkout.

Запустить Docker Engine в режиме Linux-контейнеров. Команда Compose из корня репозитория собирает образ, применяет
миграции, создает топики и ждет готовности обоих сервисов.

```text
docker compose up --build -d --wait
```

Order Service доступен на `http://127.0.0.1:8000`, Payment Service - на `http://127.0.0.1:8001`.
У обоих:
- `GET /health` - живой ли сервис
- `GET /ready` - готовность.

Для Order Service достаточно Orders DB. Payment Service также требуется готовый consumer Kafka.

Вызвать `curl`. Подставить `order_id` из ответа POST во второй запрос.

```text
curl -i --json '{"amount_minor":1250,"currency":"RUB"}' http://127.0.0.1:8000/orders
curl -i http://127.0.0.1:8000/orders/<order_id>
```

`POST /orders` возвращает `201` после коммита, включая:
- `order_id`
- `correlation_id`
- сумма
- валюта
- статус `pending_payment`
- время создания

Сумма задается целым числом от 1 до (2^63)−1 в минимальных денежных единицах.
Допустимые валюты:
- `RUB`
- `USD`
- `EUR`.

Ошибки валидации возвращают `422`, неизвестный UUID - `404`.
Симулятор выдает успех для четного числового значения `order_id` и отказ `simulated_decline` для нечетного.
Повторный GET покажет `paid` или `payment_failed`.

## Демо отказа и восстановления

Из корня проекта запустить Docker Engine и выполнить команду с Python из `.python-version`.

```text
python scripts/demo.py
```

Демо использует стандартную библиотеку Python и Docker Compose.
Освободить порты `8000`, `8001`, `19092`, `25432` и `25433`, если они заняты другим стендом.
Скрипт использует настройки из `.env.example`, создает отдельный проект Compose и удаляет его контейнеры и тома после запуска, в том числе при ошибке.

| Этап (поле `stage`) | Что показывает строка JSON |
|---|---|
| `normal` | HTTP `201 pending_payment`, итоговый GET для того же заказа, заполненный `published_at` и подтвержденное Kafka-смещение |
| `broker_stopped` | Kafka остановлена. Order Service отвечает `200` на `/ready` и `201` на новый заказ. PostgreSQL показывает `pending_payment` и `published_at: null` |
| `recovered` | После запуска Kafka второй заказ получает итоговый статус. `order_id`, `event_id` и `correlation_id` прежние, `published_at` заполнен, смещение подтверждено |

В `kafka` указаны партиция и offset события `order.created`, а также позиция группы `payment-service.v1` до и после обработки. Подтвержденная позиция соответствует следующему offset. Значение `null` в `committed_before` означает, что группа еще ничего не подтвердила в этой партиции. Поля с суффиксом `_ms` показывают время на стороне клиента. Замер восстановления включает запуск брокера и ожидание Docker healthcheck. В каждом условии выполняется один заказ, поэтому значения описывают конкретный прогон стенда.

### Холодный старт без Kafka

Юзать новое имя Compose-проекта. Если обычный стенд занимает порты - освободить их командой `docker compose down`.

```text
docker compose -p mvp080-cold up -d --wait kafka
docker compose -p mvp080-cold stop kafka
docker compose -p mvp080-cold up --build -d --wait order-service
docker compose -p mvp080-cold ps --all
curl -i http://127.0.0.1:8000/ready
curl -i --json '{"amount_minor":1250,"currency":"RUB"}' http://127.0.0.1:8000/orders
```

В списке контейнеров `kafka` имеет статус `Exited`, `kafka-init` отсутствует. Ожидаемые ответы HTTP - `200` и `201`.
Подставить UUID из ответа в оба запроса и проверить данные отдельным соединением `psql`.
Заказ имеет статус `pending_payment`, `published_at` пуст.

```text
docker compose -p mvp080-cold exec -T orders-db psql -U orders -d orders -c "SELECT id, status FROM orders WHERE id = '<order_id>'"
docker compose -p mvp080-cold exec -T orders-db psql -U orders -d orders -c "SELECT event_id, topic, published_at FROM outbox WHERE order_id = '<order_id>'"
docker compose -p mvp080-cold up --build -d --wait payment-service
curl -i http://127.0.0.1:8000/orders/<order_id>
```

Последний запуск поднимет Kafka, инициализатор и Payment Service. Order Service продолжит работу в исходном контейнере.
Повторять GET для исходного заказа до `paid` или `payment_failed`.
Для проверки публикации - повторить запрос к outbox и проверить заполненное `published_at`.

### Остановка и логи

`docker compose stop order-service payment-service` подает SIGTERM обоим процессам. В логах видно завершение HTTP и фоновой работы.
`order_id`, `event_id` и `correlation_id` в выводе `docker compose logs --no-log-prefix order-service payment-service`.
`docker compose down` - удаляет контейнеры, данные сохраняются в именованных томах.
Для холодного сценария - добавить `-p mvp080-cold` после `docker compose` в каждой из команд.

### Переменные окружения

Демонстрационные значения уже заданы в Compose. [Пример `.env`](.env.example) можно использовать как шаблон для `docker compose --env-file <файл> up --build -d --wait`.

| Переменные | Назначение |
|---|---|
| `ORDER_SERVICE_PORT`, `PAYMENT_SERVICE_PORT` | HTTP-порты хоста, по умолчанию `8000`, `8001` |
| `ORDERS_DB_PORT`, `PAYMENTS_DB_PORT`, `KAFKA_PORT` | Порты хоста для PostgreSQL и Kafka, по умолчанию `25432`, `25433`, `19092` |
| `ORDERS_DATABASE_URL`, `PAYMENTS_DATABASE_URL` | URL PostgreSQL сервиса и его миграции, внутри Compose используются `orders-db:5432` и `payments-db:5432` |
| `KAFKA_BOOTSTRAP_SERVERS` | Адрес брокера для сервисов, внутри сети Compose `kafka:29092`, с хоста `127.0.0.1:19092` |
| `SERVICE_HOST` | Адрес привязки HTTP внутри процесса. Compose задает `0.0.0.0`, локальный запуск по умолчанию использует `127.0.0.1` |

Compose публикует все порты только на loopback. Учетные данные в примере предназначены для локального стенда.

## Проверки

```text
uv python install
uv sync --locked
uv lock --check
uv run --no-sync --offline --no-python-downloads python scripts/verify.py
uv run --no-sync --offline --no-python-downloads python -m pytest -q integration_tests
```

Для интеграционных тестов нужны Docker Engine с Linux-контейнерами и Docker Compose. GitHub Actions выполняет базовые проверки на Windows и Ubuntu, а интеграции и демо на Ubuntu.
