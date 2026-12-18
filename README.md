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

Запустите Docker Engine в режиме Linux-контейнеров. При первом запуске из корня репозитория создайте шесть файлов паролей.
Compose соберёт образ, подготовит роли, применит миграции, настроит права runtime, создаст топики и дождётся готовности сервисов.

```text
uv run scripts/init_secrets.py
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
Ответ `422` содержит список `detail` с полями `loc`, `msg` и `type`. Сообщения и пути выбираются из безопасного списка.
Для расширений запроса с неизвестным именем и для повреждённого JSON путь сокращён до `["body"]`.
Исходные значения, дополнительные имена полей и контекст валидации отсутствуют в ответе и логах.
Оба маршрута заказов объявляют эту структуру в OpenAPI.

Симулятор выдает успех для четного числового значения `order_id` и отказ `simulated_decline` для нечетного.
Повторный GET покажет `paid` или `payment_failed`.

### Временная недоступность PostgreSQL

При запуске из текущего кода временная остановка базы после успешного старта оставляет процесс приложения живым.
`GET /health` продолжает отвечать `200`. `GET /ready` затронутого сервиса и операции HTTP, требующие этой БД,
возвращают `503`. Уже принятые заказы сохраняются. После возврата базы и обязательных компонентов готовность
восстанавливается без перезапуска приложения. На холодном старте подключение к своей БД обязательно.

Фоновые задачи ждут от 0,5 до 8 секунд между попытками доступа к БД. При остановке ожидание прерывается.
Издатель заново читает outbox, учитывая возможный коммит предыдущей транзакции и срок аренды. Consumer возвращается к
подтверждённой позиции Kafka и фиксирует следующий offset только после коммита БД. Повтор события сохраняет один
платёж для того же заказа. Ошибки схемы, ограничений и конфигурации передаются вызывающему коду.

При потере соединения на коммите исход запроса `POST /orders` с ответом `503` может быть неизвестен.
Автоматический повтор выключен. У API нет клиентского ключа идемпотентности, поэтому повторная отправка
может создать второй заказ.

## Демо отказа и восстановления

Запустите Docker Engine с Linux-контейнерами и выполните из корня проекта одну из команд.

```text
uv run scripts/demo.py
uv run scripts/demo.py --interactive
```

Демо требует Docker Compose 2.24.4 или новее. Каждый прогон использует свой Compose-проект, сеть, тома и временные файлы
паролей. PostgreSQL,
Kafka и Payment Service доступны внутри сети демо. Docker назначает свободный loopback-порт для Order Service,
поэтому основной стенд может работать одновременно с демо. Скрипт удаляет контейнеры, сеть, тома и образы своего проекта
вместе с временными файлами паролей после завершения, при исключении и при прерывании через Ctrl+C.

Автоматический режим выводит три строки JSON. Интерактивный режим включает `LOG_LEVEL=DEBUG`, показывает реальные
HTTP-ответы, строки PostgreSQL, позиции Kafka и журналы обоих сервисов для выбранного заказа. Между этапами нажимайте
Enter. Клавиша `s` с последующим Enter открывает Swagger UI, адрес которого также выводится в начале прогона.

| Этап (поле `stage`) | Что показывает строка JSON |
|---|---|
| `normal` | HTTP `201 pending_payment`, итоговый GET для того же заказа, заполненный `published_at` и подтвержденное Kafka-смещение |
| `broker_stopped` | Kafka остановлена. Order Service отвечает `200` на `/ready` и `201` на новый заказ. PostgreSQL показывает `pending_payment` и `published_at: null` |
| `recovered` | После запуска Kafka второй заказ получает итоговый статус. `order_id`, `event_id` и `correlation_id` прежние, `published_at` заполнен, смещение подтверждено |

В `kafka` указаны партиция и offset события `order.created`, а также позиция группы `payment-service.v1` до и после обработки. Подтвержденная позиция соответствует следующему offset. Значение `null` в `committed_before` означает, что группа еще ничего не подтвердила в этой партиции. Поля с суффиксом `_ms` показывают время на стороне клиента. Замер восстановления включает запуск брокера и ожидание Docker healthcheck. В каждом условии выполняется один заказ, поэтому значения описывают конкретный прогон стенда.

### Холодный старт без Kafka

Этот ручной сценарий использует отдельный Compose-проект и отдельный набор паролей. В примере заданы
альтернативные порты хоста. Выполните команды в отдельной сессии PowerShell.

```powershell
uv run scripts/init_secrets.py --directory .secrets/mvp080-cold
$env:ORDERS_DB_SECRET_FILE = '.secrets/mvp080-cold/orders-db-password'
$env:ORDERS_MIGRATOR_SECRET_FILE = '.secrets/mvp080-cold/orders-migrator-password'
$env:ORDERS_RUNTIME_SECRET_FILE = '.secrets/mvp080-cold/orders-runtime-password'
$env:PAYMENTS_DB_SECRET_FILE = '.secrets/mvp080-cold/payments-db-password'
$env:PAYMENTS_MIGRATOR_SECRET_FILE = '.secrets/mvp080-cold/payments-migrator-password'
$env:PAYMENTS_RUNTIME_SECRET_FILE = '.secrets/mvp080-cold/payments-runtime-password'
$env:ORDER_SERVICE_PORT = '18000'
$env:PAYMENT_SERVICE_PORT = '18001'
$env:ORDERS_DB_PORT = '35432'
$env:PAYMENTS_DB_PORT = '35433'
$env:KAFKA_PORT = '29094'
docker compose -p mvp080-cold up -d --wait kafka
docker compose -p mvp080-cold stop kafka
docker compose -p mvp080-cold up --build -d --wait order-service
docker compose -p mvp080-cold ps --all
curl -i http://127.0.0.1:18000/ready
curl -i --json '{"amount_minor":1250,"currency":"RUB"}' http://127.0.0.1:18000/orders
```

В списке контейнеров `kafka` имеет статус `Exited`, `kafka-init` отсутствует. Ожидаемые ответы HTTP - `200` и `201`.
Подставить UUID из ответа в оба запроса и проверить данные отдельным соединением `psql`.
Заказ имеет статус `pending_payment`, `published_at` пуст.

```text
docker compose -p mvp080-cold exec -T orders-db psql -U orders -d orders -c "SELECT id, status FROM orders WHERE id = '<order_id>'"
docker compose -p mvp080-cold exec -T orders-db psql -U orders -d orders -c "SELECT event_id, topic, published_at FROM outbox WHERE order_id = '<order_id>'"
docker compose -p mvp080-cold up --build -d --wait payment-service
curl -i http://127.0.0.1:18000/orders/<order_id>
```

Последний запуск поднимет Kafka, инициализатор и Payment Service. Order Service продолжит работу в исходном контейнере.
Повторять GET для исходного заказа до `paid` или `payment_failed`.
Для проверки публикации - повторить запрос к outbox и проверить заполненное `published_at`.

### Остановка и логи

`LOG_LEVEL` задаёт минимальный уровень прикладных логов обоих сервисов. Значения — `DEBUG`, `INFO` (по умолчанию),
`WARNING`, `ERROR`, `CRITICAL`. Регистр и пробелы по краям игнорируются. Некорректное значение прерывает запуск
сервиса. Уровень сторонних библиотек при этом остаётся прежним. Логи сервисов выводятся в JSON.

Для основного стенда задайте `LOG_LEVEL=DEBUG` в `.env` либо передайте отдельный файл через `--env-file`.
Пример для PowerShell.

```powershell
$env:LOG_LEVEL = 'DEBUG'
docker compose up --build -d --wait
docker compose logs --no-log-prefix order-service payment-service
docker compose logs --no-log-prefix order-service payment-service | Select-String -SimpleMatch '<order_id>'
```

Для поиска подставьте `order_id` или `correlation_id` из ответа `POST /orders`. Поле `event_id` связывает
публикацию и получение одного события, а `correlation_id` связывает заказ с событием результата оплаты.
В DEBUG-записях Kafka `offset` указывает позицию записи, а `committed_offset` — следующую позицию группы.

`docker compose stop order-service payment-service` подает SIGTERM обоим процессам. В логах видно завершение HTTP и фоновой работы.
`docker compose down` - удаляет контейнеры, данные сохраняются в именованных томах.
Для холодного сценария - добавить `-p mvp080-cold` после `docker compose` в каждой из команд.

### Переменные окружения

Настройки сети и пути к секретам по умолчанию заданы в Compose. [Пример `.env`](.env.example) можно использовать
как шаблон для `docker compose --env-file <файл> up --build -d --wait`.

| Переменные | Назначение |
|---|---|
| `LOG_LEVEL` | Минимальный уровень прикладных JSON-логов, по умолчанию `INFO` |
| `ORDER_SERVICE_PORT`, `PAYMENT_SERVICE_PORT` | HTTP-порты хоста, по умолчанию `8000`, `8001` |
| `ORDERS_DB_PORT`, `PAYMENTS_DB_PORT`, `KAFKA_PORT` | Порты хоста для PostgreSQL и Kafka, по умолчанию `25432`, `25433`, `19092` |
| `ORDERS_DB_SECRET_FILE`, `PAYMENTS_DB_SECRET_FILE` | Пути к файлам bootstrap на хосте, по умолчанию внутри `.secrets/` |
| `ORDERS_MIGRATOR_SECRET_FILE`, `PAYMENTS_MIGRATOR_SECRET_FILE` | Пути к файлам миграций на хосте |
| `ORDERS_RUNTIME_SECRET_FILE`, `PAYMENTS_RUNTIME_SECRET_FILE` | Пути к файлам приложений на хосте |
| `ORDERS_DATABASE_URL`, `PAYMENTS_DATABASE_URL` | Строки подключения для локального запуска Python и Alembic. В Compose используются адреса `orders-db:5432` и `payments-db:5432` без паролей |
| `ORDERS_DATABASE_PASSWORD_FILE`, `PAYMENTS_DATABASE_PASSWORD_FILE` | Путь к файлу пароля для Python и Alembic. Compose задаёт его внутри контейнера |
| `KAFKA_BOOTSTRAP_SERVERS` | Адрес брокера для сервисов, внутри сети Compose `kafka:29092`, с хоста `127.0.0.1:19092` |
| `SERVICE_HOST` | Адрес привязки HTTP внутри процесса. Compose задает `0.0.0.0`, локальный запуск по умолчанию использует `127.0.0.1` |

Compose публикует все порты только на loopback. При запуске Python или Alembic вне Docker можно по-прежнему
передать существующий `*_DATABASE_URL` через окружение либо указать URL и отдельный `*_DATABASE_PASSWORD_FILE`.

## Управление секретами

`uv run scripts/init_secrets.py` генерирует шесть независимых паролей в `.secrets/`. Для Orders DB используются
`orders-db-password`, `orders-migrator-password` и `orders-runtime-password`. Файлы Payments DB имеют префикс
`payments-`. При повторном запуске валидные файлы сохраняются. Пустой, повреждённый или повторяющийся секрет
вызывает ошибку. Каждый файл содержит одну строку UTF-8 с необязательным переводом строки LF.
Специальные символы записываются без URL-кодирования.

PostgreSQL получает только пароль bootstrap через `POSTGRES_PASSWORD_FILE`. Одноразовая задача provision получает
пароли трёх ролей своей БД, формирует SCRAM-верификаторы на клиенте и настраивает роли в транзакции.
Задача migrate получает только пароль migrator, приложение — только пароль runtime. Адреса и пути видны в
конфигурации Compose. Значения читаются из файлов, исключены из Git и образа и отсутствуют в аргументах команд.
При ошибке подготовки ролей оператор получает название операции, БД и безопасный код ошибки.

Локальный Docker Compose монтирует обычные файлы. Содержимое хранится открытым текстом на диске и доступно
пользователям с правами на каталог секретов или администрирование Docker. На Linux генератор создаёт каталог с
режимом `0700` и файлы с режимом `0644`, чтобы их мог прочитать непривилегированный процесс внутри контейнера.
На POSIX существующий каталог должен принадлежать текущему пользователю и исключать доступ группы и остальных.
При небезопасных правах генератор завершает работу до записи файлов. Файлы паролей должны быть обычными файлами,
поскольку генератор отклоняет символические ссылки.
При ручной настройке используйте отдельный закрытый каталог на хосте и убедитесь, что файлы читаются из контейнера.
Переопределённые пути держите в `.secrets/` или вне контекста сборки. Демо и интеграционные тесты создают свои наборы
во временных каталогах, которые удаляются при выходе.

### Роли и привилегии PostgreSQL

| Роль | Orders DB | Payments DB | Назначение |
|---|---|---|---|
| Bootstrap | `orders` | `payments` | Администратор выделенного экземпляра, владелец БД, создание ролей и передача таблиц migrator |
| Migrator | `orders_migrator` | `payments_migrator` | Подключение к своей БД, создание объектов в `public`, владение таблицами и `alembic_version`, применение Alembic и выдача прав runtime |
| Runtime | `orders_runtime` | `payments_runtime` | Подключение к своей БД, `USAGE` на `public` и только перечисленные ниже операции |

В `v1.0.0` миграции и приложения подключались под одной bootstrap-ролью каждой БД с `rolsuper=true`.
В текущей версии migrator и runtime не имеют административных атрибутов или членств. Runtime не владеет
БД, схемой и таблицами. Права `PUBLIC`, дававшие подключение, создание временных объектов и доступ к прикладной схеме,
отзываются. Процедура рассчитана на выделенные экземпляры PostgreSQL этого стенда.

| Таблица | SELECT для runtime | INSERT для runtime | UPDATE для runtime |
|---|---|---|---|
| Orders DB · `orders` | Все поля для GET и блокировки заказа | Поля нового заказа | Только `status`, также даёт доступ к `SELECT FOR UPDATE` |
| Payments DB · `payments` | `order_id` для `ON CONFLICT` и `id` для `RETURNING` | Поля результата симуляции | Нет |
| Обе БД · `outbox` | ID, тема, сериализованное событие, состояние аренды и доставки | ID, тема, сериализованное событие, время создания | `lease_token`, `lease_expires_at`, `published_at`, `attempts`, `next_attempt_at`. Эти права также нужны для `FOR UPDATE SKIP LOCKED` |
| Обе БД · `processed_events` | `consumer_name`, `event_id` для `ON CONFLICT` и `RETURNING` | `consumer_name`, `event_id` | Нет |
| Обе БД · `alembic_version` | Нет | Нет | Нет |

Runtime не получает `DELETE`, `TRUNCATE`, DDL, право выдавать привилегии или переключаться на административные роли.
Идентификаторы создаются приложением, поэтому доступ к последовательностям не нужен. При добавлении таблицы
в миграции обновите матрицу в `scripts/database_roles.py` только после проверки фактических запросов.

### Обновление существующего стенда

1. Сделайте резервные копии обеих БД. Сохраните прежние файлы `orders-db-password`, `payments-db-password`
   и исходное имя проекта Compose. Без действующего пароля bootstrap подготовка ролей завершится ошибкой.
2. Остановите приложения командой `docker compose stop order-service payment-service`. В checkout новой версии
   выполните `uv run scripts/init_secrets.py`. Генератор добавит четыре файла и сохранит исходные.
3. Выполните `docker compose up --build -d --wait`. Задачи provision подключаются к имеющимся БД,
   передают migrator прикладные таблицы и `alembic_version`. Миграции и выдача прав выполняются в одной транзакции.
   Контейнеры приложений стартуют после её успешного завершения. Именованные тома и данные сохраняются.
4. При необходимости повторите команду запуска с теми же файлами. Ревизии Alembic не переписываются.
   Для отдельной повторной проверки используйте `docker compose run --rm --no-deps order-provision`, затем
   `docker compose run --rm --no-deps order-migrate`. Аналогичные команды доступны для `payment-provision`
   и `payment-migrate`.

### Ротация

Остановите приложения и замените нужные значения в закрытых файлах через редактор.
Для migrator и runtime соответствующий provision установит пароль из файла при повторном запуске.
Если меняется пароль bootstrap на существующем томе, назначьте тот же пароль роли внутри PostgreSQL.
Войдите через `docker compose exec orders-db psql -U orders -d orders` и используйте интерактивную
команду `\password orders`. Для Payments DB используйте `docker compose exec payments-db psql -U payments -d payments`
и `\password payments`. PostgreSQL обрабатывает `POSTGRES_PASSWORD_FILE` только при первой инициализации тома.
Выполните `docker compose up --build -d --force-recreate --wait`, чтобы перемонтировать файлы и применить пароли,
сохранив именованные тома.

### Проверка для защиты

На локальном стенде текущей версии покажите атрибуты ролей командой
`docker compose exec orders-db psql -U orders -d orders -c '\du'`.
Для Payments DB используйте `docker compose exec payments-db psql -U payments -d payments -c '\du'`.
Следующая проверка создаёт независимый Compose-проект и проверяет SQLSTATE `42501` при попытках DDL,
`TRUNCATE`, `DELETE`, смены роли и прав из реально аутентифицированных сессий runtime обеих БД.

```text
uv run python -m pytest -v integration_tests/test_compose_services.py -k runtime_roles
```

Для показа безопасного `422` отправьте синтетическое ошибочное значение и убедитесь, что ответ содержит только
`detail` с указанием поля и типа ошибки.

```text
curl -i --json '{"amount_minor":"synthetic-probe","currency":"RUB"}' http://127.0.0.1:8000/orders
```

## Проверки

```text
uv python install
uv sync --locked
uv lock --check
uv run --no-sync --offline --no-python-downloads python scripts/verify.py
uv run --no-sync --offline --no-python-downloads python -m pytest -q integration_tests
```

Для интеграционных тестов нужны Docker Engine с Linux-контейнерами и Docker Compose. GitHub Actions выполняет базовые проверки на Windows и Ubuntu, а интеграции и демо на Ubuntu.

## Выпуск образа в GHCR

CI запускает проверки при открытии и обновлении PR и при push в `main`. CD запускается при push релизного тега
`vMAJOR.MINOR.PATCH`. Он проверяет формат версии и наличие коммита в истории `origin/main`, затем выполняет тот же
набор проверок для полного SHA релиза.

После проверок CD собирает один образ Linux/amd64 из общего Dockerfile. Демо с остановкой и запуском Kafka проверяет
сервисы, задачи подготовки ролей и миграции. Задача публикации загружает проверенный образ из артефакта, сверяет
его ID и публикует его в `ghcr.io/den-sol93/event-driven-order-processing`. Образ получает теги `1.2.3` и
`sha-<полный SHA>` для Git-тега `v1.2.3`. OCI-метки указывают репозиторий, коммит, версию и описание. Итоговый
digest указан в **Summary** прогона GitHub Actions.

Публикации выполняются последовательно. CD создаёт тег после подтверждения GHCR, что манифест или пакет отсутствует.
Ошибка доступа останавливает публикацию. При наличии тега с другим образом CD завершает работу до отправки тегов.
При повторном запуске уже опубликованный тег проверяется и сохраняется. После публикации отдельный runner сверяет
обе ссылки с итоговым digest, проверяет анонимный доступ и запускает скачанный образ по digest без сборки.
Поскольку версия входит в метаданные образа,
для следующего релиза используйте новый коммит в `main`. Отправляйте один релизный тег за раз и дождитесь завершения CD.

### Создание релиза

Выберите коммит из `main` после успешного CI. Ниже показан выпуск текущего коммита `main` с примером версии.

```text
git switch main
git pull --ff-only origin main
git tag -a v1.2.3 -m "Релиз v1.2.3"
git push origin refs/tags/v1.2.3
```

Для публикации задача GitHub Actions использует встроенный `GITHUB_TOKEN` с правом `packages: write`. Если пакет уже
существует, в его **Package settings** проверьте связь с репозиторием и права этого репозитория в **Manage Actions
access**. После публикации доступность образа настраивается в **Package settings → Change visibility**. Публичный
пакет можно скачать анонимно. Для закрытого пакета нужна аутентифицированная сессия с правом чтения.
[Настройки доступа GitHub Packages](https://docs.github.com/en/packages/learn-github-packages/configuring-a-packages-access-control-and-visibility)

### Запуск из опубликованного образа

Следующие команды PowerShell запускают опубликованный `v1.0.0` из отдельного чистого клона.
Образ Linux/amd64 содержит исходный релиз. Для показа восстановления PostgreSQL, разделения ролей и безопасного
HTTP `422` используйте локальную сборку из актуального checkout. Compose-файлы для `v1.0.0` берите из его тега.

```powershell
git clone --branch v1.0.0 --depth 1 https://github.com/den-sol93/event-driven-order-processing.git demo-v1
cd demo-v1
uv run scripts/init_secrets.py
$env:ORDER_PROCESSING_IMAGE = 'ghcr.io/den-sol93/event-driven-order-processing:1.0.0'
docker compose -f compose.yaml -f compose.image.yaml pull
docker compose -f compose.yaml -f compose.image.yaml up --no-build -d --wait
docker buildx imagetools inspect $env:ORDER_PROCESSING_IMAGE
docker image inspect --format '{{json .Config.Labels}}' $env:ORDER_PROCESSING_IMAGE
```

Для интерактивного запуска того же образа используйте `uv run scripts/demo.py --image $env:ORDER_PROCESSING_IMAGE --interactive`.
Скрипт скачивает недостающие образы PostgreSQL и Kafka и создаёт отдельный стенд.

Сверьте digest из `imagetools inspect` с **Summary**, а метки `org.opencontainers.image.version` и
`org.opencontainers.image.revision` с версией и SHA релиза. Для запуска по точному digest укажите значение
`ghcr.io/den-sol93/event-driven-order-processing@sha256:<digest>` в `ORDER_PROCESSING_IMAGE`.

Для возврата к предыдущему выпуску используйте Compose-файлы этого выпуска, укажите его тег или digest и повторите
`pull` и `up --no-build` с тем же именем проекта Compose. Используйте действующие файлы секретов и проверьте совместимость схем PostgreSQL
с выбранным выпуском. Compose сохраняет именованные тома. Для локальной сборки используйте
`docker compose up --build -d --wait` с основным файлом Compose.
