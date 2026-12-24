# Event-driven Order Processing

Система принимает заказы по HTTP, асинхронно имитирует оплату и возвращает итоговый статус. Заказы, платежи и ожидающие публикации события хранятся в PostgreSQL.

## Быстрая демонстрация для проверяющего

Для запуска нужны Git, uv, Python 3.15 (версию из `.python-version` может установить uv), работающий Docker Engine с Linux-контейнерами и Docker Compose версии 2.24.4 или новее. При первом запуске нужен доступ к интернету для загрузки зависимостей и образов.

```console
git clone https://github.com/den-sol93/event-driven-order-processing.git
cd event-driven-order-processing
uv run scripts/demo.py --interactive
```

Запуск основного стенда, ручная генерация секретов и настройка `LOG_LEVEL` для демо не требуются. Скрипт создает отдельный изолированный Compose-проект с временными секретами и автоматически включает DEBUG-логирование обоих сервисов. Основной стенд и его данные не затрагиваются. После завершения скрипт удаляет контейнеры, сеть, тома и секреты демо.

1. При работающей Kafka скрипт показывает ответы Order Service на `GET /health` и `GET /ready`, ошибку валидации HTTP `422` и создание заказа через `POST /orders`. После асинхронной обработки платежа скрипт читает итоговый статус через `GET /orders/{order_id}`.
2. При остановленной Kafka API принимает второй заказ. В PostgreSQL видна запись Transactional Outbox с пустым `published_at`. После запуска Kafka скрипт проверяет доставку события с тем же `event_id` и показывает итоговый статус заказа.
3. В реальных DEBUG-логах Order Service и Payment Service можно проследить заказ по `order_id` и `correlation_id`, сверить идентификаторы событий, номер партиции, `offset` записи и подтвержденную позицию `committed_offset`.

На паузе нажать Enter для перехода к следующему этапу или ввести S и нажать Enter для открытия Swagger UI. Для досрочного завершения и очистки стенда нажать Ctrl+C. В автономном режиме Swagger UI недоступен через меню демо: интерфейс зависит от внешнего CDN. Скрипт показывает локальные HTTP-ответы и адрес схемы `/openapi.json`.

### DEBUG-логи основного стенда

Для просмотра журналов уже развернутого основного стенда указать `LOG_LEVEL=DEBUG` в файле `.env` в корне проекта. Применить настройку и открыть журналы обоих сервисов в реальном времени:

```console
docker compose up -d --wait
docker compose logs -f order-service payment-service
```

Подробные инструкции: [запуск из исходников](#быстрый-запуск-из-исходников), [автономное демо](#подготовка-и-запуск-автономного-демо), [HTTP API](#http-api-и-примеры-запросов), [восстановление после отказов](#отказоустойчивость-и-восстановление).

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

Python 3.15, FastAPI, SQLAlchemy async, Alembic, PostgreSQL 18, Kafka 4.4, Docker Compose, uv и GitHub Actions. У сервисов отдельные БД. Order Service использует Transactional Outbox: заказ и событие `order.created` записываются одной транзакцией. Payment Service аналогично сохраняет платеж и его исходящее событие. Потребители подтверждают следующий Kafka offset после коммита PostgreSQL и распознают повторную доставку по `event_id`.

## Поддерживаемые сценарии

- Создание и чтение заказа. Симулятор возвращает успех для четного числового значения UUID заказа и отказ `simulated_decline` для нечетного.
- Создание заказов при остановленной Kafka. После запуска брокера outbox доставляет накопленные события.
- При потере связи с PostgreSQL после запуска сервисы продолжают работать и возобновляют обработку после восстановления связи.
- Интерактивное демо связывает HTTP, PostgreSQL, Kafka и DEBUG-логи через `order_id` и `correlation_id`.

## Требования к окружению

Git, uv, Python 3.15, работающий Docker Engine с Linux-контейнерами и Docker Compose 2.24.4 или новее. Для первоначальной подготовки требуется доступ к реестрам пакетов и образов, а также место на диске для образов и томов. Опубликованный GHCR-образ собран для Linux/amd64.

## Быстрый запуск из исходников

```console
git clone https://github.com/den-sol93/event-driven-order-processing.git
cd event-driven-order-processing
uv run scripts/init_secrets.py
docker compose up --build -d --wait
docker compose ps
```

Order Service доступен на `http://127.0.0.1:8000`, Payment Service на `http://127.0.0.1:8001`. При конфликте портов указать свободные порты в `.env` или переменных окружения. Имена переменных приведены в `.env.example`. Для остановки с сохранением данных выполнить `docker compose down`.

```console
uv run scripts/demo.py
uv run scripts/demo.py --interactive
```

Автоматический режим выводит по строке JSON для трех этапов: обычной обработки, создания заказа при остановленной Kafka и завершения обработки после запуска брокера. Интерактивный режим добавляет локальные HTTP-ответы, строки outbox, partition и offset, DEBUG-логи и паузы на Enter. Чтобы открыть Swagger UI, ввести `s` и нажать Enter. Для загрузки интерфейса нужен доступ к CDN.

## Запуск опубликованного Docker-образа

Актуальный релиз - [v1.0.1](https://github.com/den-sol93/event-driven-order-processing/tree/v1.0.1) для Linux/amd64. Версия `1.0.1` доступна в [GHCR](https://github.com/den-sol93/event-driven-order-processing/pkgs/container/event-driven-order-processing). Digest опубликованного образа - `sha256:92e47ca52f67e42c80770776a45adc837b6e0da9760dc2701db24a7509abe7ad`.

Для запуска отдельного проекта в PowerShell использовать Compose-файлы из релизного тега.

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

Если порты заняты, указать свободные порты через переменные из `.env.example` и подставить их в адреса проверок готовности. Для остановки стенда с сохранением данных выполнить `docker compose -p demo-v101 -f compose.yaml -f compose.image.yaml` с подкомандой `down`. В Bash использовать `export ORDER_PROCESSING_IMAGE='ghcr.io/den-sol93/event-driven-order-processing@sha256:92e47ca52f67e42c80770776a45adc837b6e0da9760dc2701db24a7509abe7ad'`.

Предыдущий релиз [v1.0.0](https://github.com/den-sol93/event-driven-order-processing/tree/v1.0.0) по-прежнему опубликован как `ghcr.io/den-sol93/event-driven-order-processing:1.0.0`. Для запуска этой версии нужны Compose-файлы из `v1.0.0`, прежние bootstrap-роли и два файла секретов. Автономное демо, восстановление PostgreSQL, разделение ролей и безопасный формат 422 доступны в `v1.0.1`. Порядок обновления стенда с существующими данными описан в разделе «Управление секретами и привилегиями».

## Подготовка и запуск автономного демо

В рабочей копии `v1.0.1` до отключения сети установить зависимости и загрузить образы. Подготовка в PowerShell.

```powershell
uv python install
uv sync --locked
$env:ORDER_PROCESSING_IMAGE = 'ghcr.io/den-sol93/event-driven-order-processing@sha256:92e47ca52f67e42c80770776a45adc837b6e0da9760dc2701db24a7509abe7ad'
docker pull $env:ORDER_PROCESSING_IMAGE
docker compose -f compose.yaml -f compose.demo.yaml pull --ignore-buildable
```

Для показа из исходников можно собрать образ командой `docker build -t order-processing-defense:local .` и задать `$env:ORDER_PROCESSING_IMAGE = 'order-processing-defense:local'` вместо скачивания образа приложения. PostgreSQL и Kafka подготавливаются той же командой Compose.

Для автономной демонстрации требуется запущенный Docker Engine. Автономный запуск проверяет Engine, Compose и все образы из итоговой конфигурации. Он использует готовый образ приложения, локальные PostgreSQL и Kafka и уже установленное Python-окружение.

```powershell
uv run --no-sync --offline --no-python-downloads python -u scripts/demo.py --image $env:ORDER_PROCESSING_IMAGE --interactive --offline
```

В начале демо показывает адрес локальной схемы `/openapi.json`. Для перехода к следующему этапу нажать Enter. Скрипт выполняет `GET /health`, `GET /ready`, ошибочный и корректный `POST /orders`, затем читает заказ через `GET /orders/{order_id}`.

Для каждого запуска скрипт создает отдельный Compose-проект, сеть, тома, временные секреты и свободный loopback-порт Order Service. После завершения, ошибки или Ctrl+C скрипт удаляет временные ресурсы. Подготовленные образы можно использовать многократно. Поля `startup_ms`, `post_to_terminal_ms` и `restart_to_terminal_ms` измеряют запуск стенда, обычную обработку и восстановление после запуска Kafka. Первый и третий замеры включают ожидание готовности Docker.

## HTTP API и примеры запросов

Примеры для Bash. В PowerShell использовать `curl.exe`. Для переноса JSON в Windows PowerShell его можно передать через stdin, например `'{"amount_minor":1250,"currency":"RUB"}' | curl.exe -i --json '@-' http://127.0.0.1:8000/orders`.

```bash
curl -i http://127.0.0.1:8000/health
curl -i http://127.0.0.1:8000/ready
curl -i --json '{"amount_minor":1250,"currency":"RUB"}' http://127.0.0.1:8000/orders
ORDER_ID='uuid-из-ответа'
curl -i "http://127.0.0.1:8000/orders/$ORDER_ID"
curl -i --json '{"amount_minor":"invalid","currency":"RUB"}' http://127.0.0.1:8000/orders
curl -i http://127.0.0.1:8000/openapi.json
```

В `ORDER_ID` подставить UUID из ответа на POST. При создании заказа сервис возвращает HTTP `201` и статус `pending_payment`. После обработки GET возвращает `paid` или `payment_failed`. Допустимая сумма в минимальных денежных единицах от 1 до 2⁶³−1. Валюты `RUB`, `USD`, `EUR`. Для неизвестного UUID сервис возвращает `404`. Безопасный ответ `422` содержит список `detail` с `loc`, `msg` и `type`. Неизвестные имена полей и поврежденный JSON указывают на `body`.

## Управление секретами и привилегиями

`uv run scripts/init_secrets.py` создает шесть независимых паролей в `.secrets/` и сохраняет действующие файлы. PostgreSQL читает bootstrap-пароль через `POSTGRES_PASSWORD_FILE`. Задача provision получает три файла только своей БД. Мигратор и приложение получают по одному файлу своей роли. Каталог исключен из Git и Docker build context.

Локальный Compose монтирует обычные файлы с открытым текстом. На POSIX каталог должен принадлежать текущему пользователю и исключать доступ группы и остальных. Генератор создает каталог с режимом `0700` и файлы с режимом `0644` для чтения непривилегированным процессом контейнера. Он отклоняет небезопасный каталог и символические ссылки. Администратор Docker сохраняет доступ к секретам. При переопределении путей хранить файлы секретов в `.secrets/` или вне контекста сборки.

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

**Обновление с прежних ролей.** Сделать резервные копии обеих БД. Сохранить имя проекта Compose и действующие файлы `orders-db-password` и `payments-db-password`. Остановить приложения командой `docker compose stop order-service payment-service`. В обновленной рабочей копии выполнить `uv run scripts/init_secrets.py` и `docker compose up --build -d --wait`. Provision передаст существующие таблицы migrator, Alembic применит миграции и выдаст права runtime. Тома сохраняются. Для повторного запуска используются те же файлы секретов. Диагностика provision указывает операцию, БД и безопасный код ошибки.

**Ротация.** Остановить приложения и заменить нужные значения в закрытых файлах через редактор. Для runtime и migrator пароль применяет provision. Для bootstrap на существующем томе выполнить `docker compose exec orders-db psql -U orders -d orders` и ввести в psql `\password orders`. Для Payments DB использовать `docker compose exec payments-db psql -U payments -d payments` и `\password payments`. Затем выполнить `docker compose up --build -d --force-recreate --wait`, сохранив тома.

**Проверка ролей.** Выполнить `docker compose exec orders-db psql -U orders -d orders -c '\du'` и аналогичную команду для Payments DB. Интеграционный тест `uv run python -m pytest -v integration_tests/test_compose_services.py -k runtime_roles` проверяет отказы SQLSTATE `42501` из сессий runtime обеих БД.

## Отказоустойчивость и восстановление

**Автоматическое восстановление.** При временной недоступности Kafka outbox остается в PostgreSQL, а publisher повторяет отправку с задержкой до 30 секунд. После успешного старта временная потеря БД оставляет `/health` доступным. `/ready` затронутого сервиса и HTTP-операции с его БД возвращают `503`. Повторы доступа к БД используют задержку от 0,5 до 8 секунд. После восстановления сервисы продолжают работу. Для готовности Order Service нужна Orders DB. У Payment Service также проверяется потребитель Kafka.

Установить `LOG_LEVEL=DEBUG` в окружении Compose или `.env`, затем пересоздать приложения через `docker compose up -d --wait`. Уровень по умолчанию `INFO`. Поддерживаются `DEBUG`, `INFO`, `WARNING`, `ERROR`, `CRITICAL`. Пример поиска записей заказа в PowerShell.

```powershell
docker compose logs --no-color --no-log-prefix order-service payment-service |
    Select-String -SimpleMatch '<order_id>'
```

### Разбор заблокированной партиции Kafka

Потребитель приостанавливает только затронутую партицию и оставляет проблемный offset неподтвержденным. Это происходит при отсутствующем значении, ошибке конверта, несовпадении ключа или типа события, а также когда результат оплаты относится к отсутствующему заказу. У Order Service `/ready` проверяет доступность БД. Продвижение потребителя видно по позиции группы Kafka.

1. Найти структурированную запись `Event blocked its partition`. Пример для PowerShell:

   ```powershell
   docker compose logs --no-color --no-log-prefix order-service payment-service |
       ForEach-Object { try { $_ | ConvertFrom-Json -ErrorAction Stop } catch {} } |
       Where-Object { $_.action -eq 'Event blocked its partition' } |
       Select-Object time,service,reason,topic,partition,offset,order_id,event_id,correlation_id
   ```

   При поврежденном конверте идентификаторы могут отсутствовать. Для поиска сохранить `topic`, `partition`, `offset` и доступные UUID. Полный payload для диагностики не нужен.

2. Сравнить `CURRENT-OFFSET` и `LOG-END-OFFSET` в нужной партиции. `CURRENT-OFFSET` указывает следующую запись для группы, а `-` означает отсутствие коммита. Убедиться, что группа осталась на проблемной позиции либо перед ней.

   ```console
   docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --group order-service.v1 --describe
   docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --group payment-service.v1 --describe
   ```

   `order-service.v1` читает `payments.events.v1`, а `payment-service.v1` читает `orders.events.v1`.

3. В PostgreSQL сопоставить заказ, отметку обработки события и исходящую запись. Открыть сеанс Orders DB или Payments DB и подставить подтвержденные UUID вместо маркеров. Использовать `orders` в Orders DB, `payments` в Payments DB.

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

4. Если исходный заказ потерян и его состояние можно подтвердить по проверенной резервной копии, восстановить исходную строку с теми же `order_id`, `correlation_id` и исходными полями. Предварительно проверить копию на отдельном стенде и сверить связанное состояние обеих БД и outbox. Новый POST создает другой заказ и не устраняет причину. После исправления перезапустить соответствующий сервис командой `docker compose restart order-service` или `docker compose restart payment-service`. Потребитель перечитает запись с подтвержденной позиции группы.
5. Сверить итоговый статус и отметку события в PostgreSQL. При `LOG_LEVEL=DEBUG` найти `Kafka offset committed` с той же партицией и `committed_offset = offset + 1`. Проверить, что позиция группы продвигается и потребитель обрабатывает следующие записи партиции.
6. Если исходные данные нельзя восстановить или запись сама повреждена, сохранить текущую позицию группы, записать метаданные события и передать их ответственному за восстановление данных. Добавление исправленного события в конец журнала не разблокирует более раннюю запись.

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

Для будущего выпуска после успешного CI синхронизировать `main`, выбрать свободную версию, создать аннотированный тег командой `git tag -a <новый-тег> -m "Релиз <новый-тег>"` и отправить только этот тег командой `git push origin refs/tags/<новый-тег>`. В обеих командах `<новый-тег>` обозначает выбранный тег. Публикация использует `GITHUB_TOKEN`. Видимость и доступ Actions настраиваются в Package settings GHCR. Для закрытого пакета скачивание требует права чтения.

Сверить digest из `docker buildx imagetools inspect` со значением в Actions Summary. Метки `org.opencontainers.image.version` и `org.opencontainers.image.revision` должны совпадать с версией и SHA релиза. Для запуска по digest указать `ORDER_PROCESSING_IMAGE=ghcr.io/den-sol93/event-driven-order-processing@sha256:<digest>`. Для отката использовать Compose-файлы, тег или digest прежнего выпуска. Перед `pull` и `up --no-build` под прежним именем проекта проверить совместимость схем и секретов и сделать резервную копию. В частности, `v1.0.0` использует прежние роли PostgreSQL.

## Ограничения проекта

- Доставка at-least-once. После потери соединения на коммите `503` от `POST /orders` может означать неизвестный исход. У API нет клиентского ключа идемпотентности, и повторный запрос может создать еще один заказ.
- Холодный старт требует доступной БД каждого запускаемого сервиса. В стенде один брокер Kafka, локальные тома и симулятор платежей.
- Приостановленная запись Kafka требует вмешательства при проблеме данных. Автоматического пропуска, DLQ и отдельного административного API нет.
- Штатный Payment Service сам запускает издатель outbox. Команда `payment-outbox-publisher` служит для отдельного запуска только издателя при локальной диагностике, с настройками БД и Kafka из окружения.
