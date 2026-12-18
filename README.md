# Event-driven Order Processing

Система принимает заказы по HTTP, асинхронно имитирует оплату и возвращает итоговый статус. Проект показывает, как Transactional Outbox и идемпотентный потребитель сохраняют обработку при временных отказах и повторной доставке.

## Архитектура и технологии

```mermaid
flowchart LR
    Client[HTTP-клиент] --> Order[Order Service]
    Order <--> Orders[(Orders DB + outbox)]
    Order -->|order.created| Kafka[Kafka]
    Kafka -->|order.created| Payment[Payment Service]
    Payment <--> Payments[(Payments DB + outbox)]
    Payment -->|payment.completed / payment.failed| Kafka
    Kafka -->|результат оплаты| Order
```

Python 3.15, FastAPI, SQLAlchemy async, Alembic, PostgreSQL 18, Kafka 4.4, Docker Compose, uv и GitHub Actions. У сервисов отдельные БД. Заказ и событие `order.created` записываются одной транзакцией. Payment Service аналогично сохраняет платёж и его исходящее событие. Потребители подтверждают следующий Kafka offset после коммита PostgreSQL и распознают повторную доставку по `event_id`.

## Поддерживаемые сценарии

- Создание и чтение заказа. Симулятор возвращает успех для чётного числового значения UUID заказа и отказ `simulated_decline` для нечётного.
- Создание заказов при остановленной Kafka. После запуска брокера outbox доставляет накопленные события.
- В текущем коде сервисы переживают временную недоступность PostgreSQL после успешного старта и возобновляют обработку после восстановления.
- Интерактивное демо связывает HTTP, PostgreSQL, Kafka и DEBUG-логи через `order_id` и `correlation_id`.

## Требования к окружению

Git, uv, Python 3.15, работающий Docker Engine с Linux-контейнерами и Docker Compose 2.24.4 или новее. Для первоначальной подготовки нужны доступ к источникам пакетов и Docker-образам и свободное место для образов и томов. Опубликованный GHCR-образ собран для Linux/amd64.

## Быстрый запуск из исходников

```console
git clone https://github.com/den-sol93/event-driven-order-processing.git
cd event-driven-order-processing
uv run scripts/init_secrets.py
docker compose up --build -d --wait
docker compose ps
```

Order Service доступен на `http://127.0.0.1:8000`, Payment Service на `http://127.0.0.1:8001`. При конфликте портов задайте значения из `.env.example` в отдельном `.env` или окружении. Для остановки с сохранением данных выполните `docker compose down`.

```console
uv run scripts/demo.py
uv run scripts/demo.py --interactive
```

В автоматическом режиме три JSON-строки фиксируют обычную обработку, создание заказа без Kafka и возвращение итогового статуса после её запуска. Интерактивный режим добавляет локальные HTTP-ответы, строки outbox, partition и offset, DEBUG-логи и паузы на Enter. В обычном интерактивном режиме `s` с последующим Enter открывает Swagger UI, которому нужен доступ к CDN.

## Запуск опубликованного Docker-образа

Актуальный релиз — [v1.0.1](https://github.com/den-sol93/event-driven-order-processing/tree/v1.0.1) для Linux/amd64. Версия `1.0.1` доступна в [GHCR](https://github.com/den-sol93/event-driven-order-processing/pkgs/container/event-driven-order-processing). Digest опубликованного образа — `sha256:92e47ca52f67e42c80770776a45adc837b6e0da9760dc2701db24a7509abe7ad`.

Возьмите Compose-файлы из релизного тега и запустите отдельный проект. Команды для PowerShell.

```powershell
git clone --branch v1.0.1 --depth 1 https://github.com/den-sol93/event-driven-order-processing.git demo-v101
Set-Location demo-v101
uv run scripts/init_secrets.py
$env:ORDER_PROCESSING_IMAGE = 'ghcr.io/den-sol93/event-driven-order-processing@sha256:92e47ca52f67e42c80770776a45adc837b6e0da9760dc2701db24a7509abe7ad'
docker compose -p demo-v101 -f compose.yaml -f compose.image.yaml pull
docker compose -p demo-v101 -f compose.yaml -f compose.image.yaml up --no-build --pull never -d --wait
Invoke-RestMethod http://127.0.0.1:8000/ready
Invoke-RestMethod http://127.0.0.1:8001/ready
docker image inspect --format '{{json .Config.Labels}}' $env:ORDER_PROCESSING_IMAGE
```

При занятых портах задайте альтернативные значения из `.env.example`. Для остановки с сохранением данных повторите префикс `docker compose -p demo-v101 -f compose.yaml -f compose.image.yaml` с командой `down`. В Bash используйте `export ORDER_PROCESSING_IMAGE='ghcr.io/den-sol93/event-driven-order-processing@sha256:92e47ca52f67e42c80770776a45adc837b6e0da9760dc2701db24a7509abe7ad'`.

Предыдущий [v1.0.0](https://github.com/den-sol93/event-driven-order-processing/tree/v1.0.0) по-прежнему опубликован как `ghcr.io/den-sol93/event-driven-order-processing:1.0.0`. Для него берите Compose-файлы из `v1.0.0` и используйте прежние bootstrap-роли и два файла секретов. Автономное демо, восстановление PostgreSQL, разделение ролей и безопасный формат 422 доступны в `v1.0.1`. При переходе между выпусками с существующими данными применяйте инструкцию обновления ролей ниже.

## Подготовка и запуск автономного демо

В checkout `v1.0.1` подготовьте окружение до отключения сети. Команды для PowerShell скачивают опубликованный образ.

```powershell
uv python install
uv sync --locked
$env:ORDER_PROCESSING_IMAGE = 'ghcr.io/den-sol93/event-driven-order-processing@sha256:92e47ca52f67e42c80770776a45adc837b6e0da9760dc2701db24a7509abe7ad'
docker pull $env:ORDER_PROCESSING_IMAGE
docker compose -f compose.yaml -f compose.demo.yaml pull --ignore-buildable
```

Для показа из checkout разработки можно собрать `docker build -t order-processing-defense:local .` и задать `$env:ORDER_PROCESSING_IMAGE = 'order-processing-defense:local'` вместо скачивания образа приложения. PostgreSQL и Kafka подготавливаются той же командой Compose.

Запустите Docker локально. Автономный запуск проверяет Engine, Compose и все образы из итоговой конфигурации. Он использует готовый образ приложения, локальные PostgreSQL и Kafka и уже установленное Python-окружение.

```powershell
uv run --no-sync --offline --no-python-downloads python -u scripts/demo.py --image $env:ORDER_PROCESSING_IMAGE --interactive --offline
```

В начале демо показывает адрес локальной схемы `/openapi.json`. Нажимайте Enter для перехода между этапами. Скрипт сам выполняет `GET /health`, `GET /ready`, ошибочный и корректный `POST /orders`, затем читает заказ через `GET /orders/{order_id}`. Все ответы получены от запущенного сервиса.

Каждый прогон получает отдельный Compose-проект, сеть, тома, временные секреты и свободный loopback-порт Order Service. После завершения, ошибки или Ctrl+C скрипт удаляет временные ресурсы. Подготовленные образы можно использовать многократно. Поля `startup_ms`, `post_to_terminal_ms` и `restart_to_terminal_ms` измеряют запуск стенда, обычную обработку и восстановление после запуска Kafka. Первый и третий замеры включают ожидание готовности Docker.

## HTTP API и примеры запросов

Примеры для Bash. В PowerShell используйте `curl.exe`. Для переноса JSON в Windows PowerShell его можно передать через stdin, например `'{"amount_minor":1250,"currency":"RUB"}' | curl.exe -i --json '@-' http://127.0.0.1:8000/orders`.

```bash
curl -i http://127.0.0.1:8000/health
curl -i http://127.0.0.1:8000/ready
curl -i --json '{"amount_minor":1250,"currency":"RUB"}' http://127.0.0.1:8000/orders
ORDER_ID='подставьте-uuid-из-ответа'
curl -i "http://127.0.0.1:8000/orders/$ORDER_ID"
curl -i --json '{"amount_minor":"invalid","currency":"RUB"}' http://127.0.0.1:8000/orders
curl -i http://127.0.0.1:8000/openapi.json
```

Укажите UUID из ответа POST в `ORDER_ID`. Заказ возвращается со статусом `201 pending_payment`, затем один из итоговых статусов `paid` или `payment_failed` виден через GET. Допустимая сумма в минимальных денежных единицах от 1 до 2⁶³−1. Валюты `RUB`, `USD`, `EUR`. Неизвестный UUID возвращает `404`. Безопасный ответ `422` содержит список `detail` с `loc`, `msg` и `type`. Неизвестные имена полей и повреждённый JSON указывают на `body`.

## Управление секретами и привилегиями

`uv run scripts/init_secrets.py` создаёт шесть независимых паролей в `.secrets/` и сохраняет действующие файлы. PostgreSQL читает bootstrap-пароль через `POSTGRES_PASSWORD_FILE`. Задача provision получает три файла только своей БД. Мигратор и приложение получают по одному файлу своей роли. Каталог исключён из Git и Docker build context.

Локальный Compose монтирует обычные файлы с открытым текстом. На POSIX каталог должен принадлежать текущему пользователю и исключать доступ группы и остальных. Генератор создаёт каталог с режимом `0700` и файлы с режимом `0644` для чтения непривилегированным процессом контейнера. Он отклоняет небезопасный каталог и символические ссылки. Администратор Docker сохраняет доступ к секретам. Переопределённые пути держите в `.secrets/` или вне контекста сборки.

| Роль | Orders DB | Payments DB | Назначение |
|---|---|---|---|
| Bootstrap | `orders` | `payments` | Администратор отдельного экземпляра, владелец БД |
| Migrator | `orders_migrator` | `payments_migrator` | Владение таблицами и `alembic_version`, Alembic и выдача прав runtime |
| Runtime | `orders_runtime` | `payments_runtime` | Подключение только к своей БД, `USAGE` на `public` и операции из таблицы ниже |

| Таблица | SELECT для runtime | INSERT для runtime | UPDATE для runtime |
|---|---|---|---|
| Orders · `orders` | Все поля для GET и блокировки | Поля нового заказа | `status`, также нужен для `FOR UPDATE` |
| Payments · `payments` | `order_id` для `ON CONFLICT`, `id` для `RETURNING` | Поля результата | Нет |
| Обе БД · `outbox` | ID, тема, событие, состояние аренды и доставки | ID, тема, событие, время создания | Поля аренды, доставки и повторов, также нужны для `FOR UPDATE SKIP LOCKED` |
| Обе БД · `processed_events` | `consumer_name`, `event_id` | `consumer_name`, `event_id` | Нет |
| Обе БД · `alembic_version` | Нет | Нет | Нет |

Права `PUBLIC` на подключение, временные объекты и прикладную схему отозваны. Runtime не владеет объектами и не получает административных прав, DDL, `DELETE`, `TRUNCATE` или доступа к последовательностям.

**Обновление с прежних ролей.** Сохраните резервные копии обеих БД, имя проекта Compose и действующие файлы `orders-db-password` и `payments-db-password`. Остановите приложения командой `docker compose stop order-service payment-service`. В новом checkout выполните `uv run scripts/init_secrets.py` и `docker compose up --build -d --wait`. Provision передаст существующие таблицы migrator, Alembic применит миграции и выдаст права runtime. Тома сохраняются. Процедуру можно повторить с теми же файлами. Диагностика provision указывает операцию, БД и безопасный код ошибки.

**Ротация.** Остановите приложения и замените нужные значения в закрытых файлах через редактор. Для runtime и migrator пароль применяет provision. Для bootstrap на существующем томе выполните `docker compose exec orders-db psql -U orders -d orders` и используйте интерактивное `\password orders`. Для Payments DB используйте `docker compose exec payments-db psql -U payments -d payments` и `\password payments`. Затем выполните `docker compose up --build -d --force-recreate --wait`, сохранив тома.

**Проверка ролей.** Выполните `docker compose exec orders-db psql -U orders -d orders -c '\du'` и аналогичную команду для Payments DB. Интеграционный тест `uv run python -m pytest -v integration_tests/test_compose_services.py -k runtime_roles` проверяет отказы SQLSTATE `42501` из сессий runtime обеих БД.

## Отказоустойчивость и восстановление

**Автоматическое восстановление.** При временной недоступности Kafka outbox остаётся в PostgreSQL, а publisher повторяет отправку с задержкой до 30 секунд. После успешного старта временная потеря БД оставляет `/health` доступным. `/ready` затронутого сервиса и HTTP-операции с его БД возвращают `503`. Повторы доступа к БД используют задержку от 0,5 до 8 секунд. После восстановления сервисы продолжают работу. Для готовности Order Service нужна Orders DB. У Payment Service также проверяется потребитель Kafka.

Установите `LOG_LEVEL=DEBUG` в окружении Compose или `.env`, затем пересоздайте приложения через `docker compose up -d --wait`. Уровень по умолчанию `INFO`. Поддерживаются `DEBUG`, `INFO`, `WARNING`, `ERROR`, `CRITICAL`. Поиск записей заказа в PowerShell

```powershell
docker compose logs --no-color --no-log-prefix order-service payment-service |
    Select-String -SimpleMatch '<order_id>'
```

### Разбор заблокированной партиции Kafka

Потребитель приостанавливает только затронутую партицию и оставляет проблемный offset неподтверждённым. Это происходит при отсутствующем значении, ошибке конверта, несовпадении ключа или типа события, а также когда результат оплаты относится к отсутствующему заказу. Готовность Order Service подтверждает доступ к БД, а продвижение потребителя определяют отдельно.

1. Найдите структурированную запись `Event blocked its partition`. Например, в PowerShell

   ```powershell
   docker compose logs --no-color --no-log-prefix order-service payment-service |
       ForEach-Object { try { $_ | ConvertFrom-Json -ErrorAction Stop } catch {} } |
       Where-Object { $_.action -eq 'Event blocked its partition' } |
       Select-Object time,service,reason,topic,partition,offset,order_id,event_id,correlation_id
   ```

   При повреждённом конверте идентификаторы могут отсутствовать. Для поиска сохраните `topic`, `partition`, `offset` и доступные UUID. Полный payload для диагностики не нужен.

2. Сравните `CURRENT-OFFSET` и `LOG-END-OFFSET` в нужной партиции. `CURRENT-OFFSET` указывает следующую запись для группы, а `-` означает отсутствие коммита. Проверьте, что группа осталась на проблемной позиции либо перед ней.

   ```console
   docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --group order-service.v1 --describe
   docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --group payment-service.v1 --describe
   ```

   `order-service.v1` читает `payments.events.v1`, а `payment-service.v1` читает `orders.events.v1`.

3. В PostgreSQL сопоставьте заказ, отметку обработки события и исходящую запись. Откройте сеанс Orders DB или Payments DB и подставьте подтверждённые UUID вместо маркеров. Используйте `orders` в Orders DB, `payments` в Payments DB.

   ```console
   docker compose exec orders-db psql -X -U orders -d orders
   docker compose exec payments-db psql -X -U payments -d payments
   ```

   ```sql
   SELECT id, correlation_id, status FROM orders WHERE id = '<order_id>';
   SELECT id, order_id, status FROM payments WHERE order_id = '<order_id>';
   SELECT event_id, topic, published_at, attempts FROM outbox WHERE order_id = '<order_id>';
   SELECT consumer_name, event_id FROM processed_events WHERE event_id = '<event_id>';
   ```

4. Если исходный заказ потерян и его состояние можно подтвердить по проверенной резервной копии, восстановите подлинную строку с теми же `order_id`, `correlation_id` и исходными полями. Сначала проверьте копию на отдельном стенде и сверьте связанное состояние обеих БД и outbox. Новый POST создаёт другой заказ и не устраняет причину. После исправления перезапустите затронутый consumer командой `docker compose restart order-service` или `docker compose restart payment-service`. Потребитель перечитает запись с подтверждённой позиции группы.
5. Сверьте итоговый статус и отметку события в PostgreSQL. При DEBUG найдите `Kafka offset committed` с той же партицией и `committed_offset = offset + 1`. Подтвердите продвижение группы и обработку уже имеющихся следующих записей этой партиции.
6. Если исходные данные нельзя восстановить или запись сама повреждена, оставьте позицию группы без изменений, сохраните метаданные и эскалируйте разбор. Добавление исправленного события в конец журнала не разблокирует более раннюю запись.

## Запуск тестов

```console
uv sync --locked
uv lock --check
uv run --no-sync --offline --no-python-downloads python scripts/verify.py
uv run --no-sync --offline --no-python-downloads python -m pytest -q integration_tests
```

Штатная проверка включает Ruff с профилем `E4`, `E7`, `E9`, `F`, `I`, форматирование Ruff, строгий mypy и базовые тесты с порогом 100% покрытия строк и ветвлений `src`. Интеграции используют реальные PostgreSQL и Kafka в изолированных стендах и проверяют в том числе повторную доставку, отказы и права runtime.

## CI/CD

CI проверяет PR и push в `main`. Базовые проверки идут на Ubuntu и Windows, интеграции и Compose-демо на Ubuntu. CD при отправке нового тега `vMAJOR.MINOR.PATCH` проверяет принадлежность коммита к `main`, повторяет проверки для релизного SHA, собирает универсальный образ и проверяет его запуском демо. В GHCR попадает этот же образ с тегами версии и `sha-<полный SHA>` и метками OCI. Digest указан в Summary. Конфликтующий тег останавливает публикацию.

Для будущего выпуска после зелёного CI синхронизируйте `main`, выберите новую свободную версию, создайте аннотированный тег командой `git tag -a <новый-тег> -m "Релиз <новый-тег>"` и отправьте только его через `git push origin refs/tags/<новый-тег>`. Замените маркеры действительным тегом перед выполнением. Публикация использует `GITHUB_TOKEN`. Видимость и доступ Actions настраиваются в Package settings GHCR. Для закрытого пакета скачивание требует права чтения.

Сверьте digest образа через `docker buildx imagetools inspect` с Summary, а `org.opencontainers.image.version` и `org.opencontainers.image.revision` с версией и SHA. Для точного запуска задайте `ORDER_PROCESSING_IMAGE=ghcr.io/den-sol93/event-driven-order-processing@sha256:<digest>`. Для отката возьмите Compose-файлы, тег или digest прежнего выпуска. Перед `pull` и `up --no-build` под прежним именем проекта проверьте совместимость схем и секретов и сделайте резервную копию. В частности, `v1.0.0` использует прежние роли PostgreSQL.

## Ограничения проекта

- Доставка at-least-once. После потери соединения на коммите `503` от `POST /orders` может означать неизвестный исход. У API нет клиентского ключа идемпотентности, и повторный запрос может создать ещё один заказ.
- Холодный старт требует доступной БД каждого запускаемого сервиса. В стенде один брокер Kafka, локальные тома и симулятор платежей.
- Приостановленная запись Kafka требует вмешательства при проблеме данных. Автоматического пропуска, DLQ и отдельного административного API нет.
- Штатный Payment Service сам запускает издатель outbox. Команда `payment-outbox-publisher` служит для отдельного запуска только издателя при локальной диагностике, с настройками БД и Kafka из окружения.
