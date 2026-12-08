# ADR-0004. Стенд KRaft и структура Python-пакетов

**Статус:** принято для MVP.

## Инфраструктура

Docker Compose запускает две PostgreSQL 18.7 и Apache Kafka 4.4.0. Для каждого сервиса предусмотрен отдельный именованный том. Для Kafka режим KRaft объединяет broker и controller на одном узле. Фиксированный `CLUSTER_ID` соответствует хранилищу стенда. Том `kafka-data` смонтирован в `/var/lib/kafka/data`, где Kafka хранит данные партиций и метаданные KRaft. Пересоздание контейнера сохраняет том. Конфигурация рассчитана на локальные сценарии отказа процесса при сохранности диска. [Пример Apache Kafka для одного узла](https://github.com/apache/kafka/blob/4.4.0/docker/examples/docker-compose-files/single-node/plaintext/docker-compose.yml)

- Межконтейнерный listener Kafka — `kafka:29092`. Внешний listener опубликован только на loopback, по умолчанию `127.0.0.1:19092`. Контроллер доступен внутри сети Compose.
- Автосоздание топиков выключено. Повторяемая команда `docker compose run --rm kafka-init` создаёт `orders.events.v1` и `payments.events.v1`, по три партиции, с репликацией 1, `cleanup.policy=delete` и retention 7 суток. Групповые смещения хранятся 7 суток. Ключ прикладных событий — `order_id`. Размер retention должен покрывать согласованное окно простоя и воспроизведения.
- Producer на aiokafka использует `acks="all"` и `enable_idempotence=True`. Для учебного брокера `min.insync.replicas=1`. Прикладное устранение повторов после перезапуска publisher обеспечивает Idempotent Consumer из [ADR-0002](0002-outbox-and-inbox.md).
- Consumer использует `enable_auto_commit=False` и `auto_offset_reset="earliest"`. Новая группа начинает с первой доступной записи. Существующее смещение имеет приоритет. Истечение retention ограничивает replay оставшимися данными. Признаки потери истории при выходе за окно retention рассматриваются в эксплуатационном руководстве MVP-090.
- Хостовая совместимость обеспечивается бинарным psycopg 3 и SQLAlchemy 2.x Async. Для совместимого запуска async PostgreSQL на Windows используется `asyncio.SelectorEventLoop` через `loop_factory`. Точные версии зависимостей берутся из `uv.lock`. Проверки используют настоящий стенд через Testcontainers.

## Модули и упаковка

К началу MVP-020 один корневой проект uv и один lock-файл обслуживают `src/order_service`, `src/payment_service` и `src/event_contracts`. Сервисы имеют свои точки запуска и миграции Alembic. Пакеты сервисов импортируют общий контракт событий без зависимости друг от друга. Миграционные цепочки хранятся раздельно в `migrations/order` и `migrations/payment`.

В MVP-050 добавлен общий пакет `src/outbox_publisher` с портами, сценарием публикации и адаптерами. Каждый сервис передаёт ему свою таблицу outbox и фабрику сессий.

uv workspace полезен, если пакеты станут самостоятельными дистрибутивами с собственными зависимостями и жизненным циклом релизов. Для двух процессов MVP достаточно одного проекта. Все пакеты в `src/` входят в один запуск coverage с проверкой 100% строк и ветвлений. [Документация uv о workspaces](https://docs.astral.sh/uv/concepts/projects/workspaces/)
