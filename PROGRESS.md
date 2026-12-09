# Журнал проекта

## MVP-000 · 2026-12-07 · выполнено

**Результат.** Изучены AGENTS.md экспериментального проекта, исходники пула и lifespan, тесты транзакций и восстановления, проверочные скрипты и настройки Aider. Перенесены подходы с явным владением ресурсами, ограниченными дедлайнами, проверкой отката вторым соединением и единой командой верификации. Экспериментальный репозиторий просмотрен в режиме чтения, списки его изменений до и после совпали.

Спроектированы два сервиса, их транзакции и восстановление после отказов. Подготовлены конфигурация Python, lock-файл, правила Git и матрица GitHub Actions. Aider с выбранной Qwen применил точечный diff к .gitignore. Отдельный профиль модели и файлы её истории размещаются вне репозитория.

**Файлы.** AGENTS.md, README.md, ROADMAP.md, PROGRESS.md, ARCHITECTURE.md, три ADR в docs/adr/, .python-version, pyproject.toml, uv.lock, .editorconfig, .gitattributes, .gitignore, scripts/verify.py, tests/test_text_files.py и .github/workflows/checks.yml.

**Проверки.**

- Windows и Linux x86_64 в Docker: установка по lock-файлу, `uv lock --check`, Ruff check, Ruff format --check, строгий mypy и pytest прошли. На каждой платформе pytest выполнил 1 тест правил кодировки и окончаний строк.
- Git исключает файлы окружения, историю Aider, .venv и локальные файлы IDE. Имя .env.example доступно для добавления. GitHub Actions подготовлен к запуску после публикации.
- Подтверждены PowerShell 7.7.0, Git 2.52.0, uv 0.13.10, CPython 3.15.2, Docker Engine 29.7.2, Compose 5.4.0, Ollama 0.40.19, Aider 0.86.2 и Codex CLI 0.174.0. Отдельный профиль Aider загружается с `ollama_chat/qwen-dev-p0:latest` и `diff`.
- Для вывода Aider в PowerShell потребовался UTF-8. Многофайловое создание с пустыми SEARCH-блоками вернуло ошибки формата, поэтому Codex подготовил базовые файлы, а Qwen получила одну адресную правку. Сломанный ярлык Python 3.10 вне проекта не мешает закреплённому Python 3.15.2.
- Прикладные модули, тесты отказов и измерение прикладного покрытия начнутся по ROADMAP.md. Kafka-клиент, драйвер БД и образы предстоит подтвердить на следующем этапе.

**Коммит.** `chore: bootstrap order processing project` в локальной `main`.

**Следующий шаг.** MVP-010 — проверить Python 3.15 с асинхронными адаптерами PostgreSQL и Kafka, поднять реальную инфраструктуру и зафиксировать совместимые версии.

## MVP-000.1 · 2026-12-07 · выполнено

**Результат.** Переработан AGENTS.md по семи публичным источникам и правилам эксперимента ai-test-aider. Уточнены границы постоянных правил, инженерные требования и порядок работы Codex с Aider. Команды установки и проверки сверены с GitHub Actions.

**Файлы.** AGENTS.md и PROGRESS.md.

**Проверки.** На Windows прошли `uv sync --locked`, `uv lock --check`, `scripts/verify.py` через команду CI (Ruff check, Ruff format, mypy и 1 тест pytest), проверка ссылок AGENTS.md и `git diff --check`.

**Коммит.** `docs: refine coding agent instructions` в локальной ветке `feature/mvp-000-agents`.

**Следующий шаг.** MVP-010 остаётся следующей инженерной задачей.

## MVP-010 · 2026-12-07 · выполнено

**Результат.** Коммит `083b3fa` с AGENTS.md интегрирован в `main` через fast-forward, убран дублирующий заголовок. Замечания ревью отражены в плане и ADR. Собран стенд с двумя PostgreSQL 18.7, Kafka 4.4.0 в KRaft и отдельными томами. Проверенные зависимости закреплены в uv.lock. Для MVP выбран один uv-проект с тремя прикладными пакетами под `src/`. Aider с текущей Qwen подготовил Compose и проверку PostgreSQL. Codex исправил параметры конфигурации, код теста и окончания строк после ревью.

**Файлы.** AGENTS.md, README.md, ROADMAP.md, ARCHITECTURE.md, PROGRESS.md, ADR-0002–0004, compose.yaml, pyproject.toml, uv.lock, integration_tests/ и .github/workflows/checks.yml.

**Проверки.**

- Windows и Linux x86_64 с CPython 3.15.2: установка по lock-файлу, проверка lock, Alembic CLI, асинхронное подключение к обеим PostgreSQL, публикация в Kafka, ручной commit и чтение со следующего доступного смещения.
- Windows: Ruff check, Ruff format, строгий mypy и 1 базовый тест pytest прошли. Четыре интеграционных теста прошли через Testcontainers, включая повторное создание топиков и сохранение записи и группового смещения после полного пересоздания контейнера Kafka. На Linux клиентские пробы выполнены внутри сети стенда.
- Kafka CLI подтвердил кластер KRaft с одним контроллером, выключенное автосоздание топиков, `min.insync.replicas=1` и retention сообщений и смещений 7 суток. Одноразовые стенды остановлены, их тестовые тома удалены.
- В CI настроен Linux-запуск тестов инфраструктуры. Первый запуск GitHub Actions зависит от разрешения на подключение репозитория и публикацию.
- Холодный старт Order Service с недоступной Kafka, сбои consumer после PostgreSQL commit и порог прикладного покрытия остаются критериями реализации своих задач по ROADMAP.md.

**Коммит.** `feat: verify kafka and postgres infrastructure` в локальной ветке `feature/mvp-010-infrastructure`.

**Следующий шаг.** MVP-020 — добавить контракты v1 и включить фактическую проверку 100% покрытия строк и ветвлений прикладных пакетов в общей команде и CI.

## MVP-010.1 · 2026-12-07 · подключение GitHub

**Результат.** Создан [закрытый репозиторий](https://github.com/den-sol93/event-driven-order-processing), настроен origin, отправлены `main` и `feature/mvp-010-infrastructure`. Из feature-ветки открыт [PR №1](https://github.com/den-sol93/event-driven-order-processing/pull/1) с объёмом изменений, результатами локальных проверок и критериями приёмки.

**Файлы.** .github/workflows/checks.yml и PROGRESS.md.

**Проверки.**

- Перед отправкой Gitleaks проверил три коммита, секретов не обнаружил. Отдельная проверка отслеживаемых файлов и деревьев коммитов не обнаружила приватных путей или файлов Aider. Совпадение по паролю проверено вручную: значение берётся из роли локального интеграционного теста.
- [Первый запуск main](https://github.com/den-sol93/event-driven-order-processing/actions/runs/47898790720) и [первый запуск PR](https://github.com/den-sol93/event-driven-order-processing/actions/runs/47898799950) прошли на Windows и Ubuntu. В PR успешно выполнен и шаг интеграционных тестов на Ubuntu.
- Первый запуск показал, что закреплённый setup-uv игнорирует параметр `python-version-file`. В PR добавлен явный шаг `uv python install`, который использует `.python-version`. Локально подтверждены Python 3.15.2, проверка lock-файла, Ruff, mypy и pytest. Результаты последнего запуска доступны в [Checks PR №1](https://github.com/den-sol93/event-driven-order-processing/pull/1/checks).

**Коммит.** `ci: install pinned Python and record GitHub checks` в `feature/mvp-010-infrastructure`.

**Следующий шаг.** PR открыт и ожидает решения владельца о слиянии. Следующая инженерная задача — MVP-020.

## MVP-020 · 2026-12-07 · выполнено

**Результат.** После успешных проверок Windows и Ubuntu на `c0c6810` PR №1 объединён merge-коммитом `05423e0`. Локальная `main` синхронизирована, feature-ветки сохранены. В новом PR реализованы строгие контракты `order.created`, `payment.completed`, `payment.failed`, JSON-кодек, ключ и топики Kafka. Общая команда проверки теперь измеряет покрытие всех пакетов в `src/`.

**Файлы.** src/event_contracts/, src/order_service/, src/payment_service/, tests/test_event_contracts.py, scripts/verify.py, pyproject.toml, uv.lock, README.md, ARCHITECTURE.md, docs/event-contracts-v1.md, ADR-0005 и PROGRESS.md.

**Проверки.**

- Qwen через Aider реализовала схемы и кодек и подготовила черновик тестов. Codex исправил валидацию версии и тестовые примеры. Проверены явная версия, тип события, UTC, идентификаторы, состав и ограничения payload.
- Windows, Python 3.15.2: `uv lock --check`, Ruff check, Ruff format, строгий mypy и 25 тестов pytest прошли. Покрыты 36 из 36 исполняемых строк и 4 из 4 ветвлений. Четыре интеграционных теста Testcontainers прошли.
- Неимпортированный пробный модуль и отдельная непокрытая ветвь при полном покрытии строк каждый вызывали отказ общей проверки. Временные пробы удалены, штатная проверка повторно прошла. В собранном wheel подтверждено наличие трёх прикладных пакетов.

**Коммит.** `feat: add versioned event contracts and coverage gate` в `feature/mvp-020-event-contracts`.

**Следующий шаг.** Ревью PR MVP-020, затем MVP-030 — отдельные миграции Alembic и единицы работы.

## MVP-020.1 · 2026-12-07 · финальное ревью контрактов

**Результат.** Проверены выбор payload по event_type, строгая версия схемы, UUID, денежные значения, timestamp с UTC и сохранение идентификаторов при JSON round trip. Существующие тесты проходят. Дополнительные примеры с чужим payload, ошибочными UUID, отрицательной и дробной суммой проверены локально. Код и тесты контрактов оставлены без изменений.

**Файлы.** PROGRESS.md.

**Проверки.** Ruff check, Ruff format, mypy и 25 тестов pytest прошли с покрытием 100% строк и ветвлений. Четыре интеграционных теста прошли. Первый запуск Actions для PR №2 остался в очереди без заданий; GitHub отклонил запросы отмены и повторного запуска. Обновление PR запрашивает новую проверку.

**Коммит.** `docs: record final MVP-020 review` в `feature/mvp-020-event-contracts`.

**Следующий шаг.** Проверить Actions для последнего HEAD PR №2. После успешного прогона объединить PR merge-коммитом и перейти к MVP-030.

## MVP-030 · 2026-12-08 · выполнено

**Результат.** После успешного [GitHub Actions на c46af3c](https://github.com/den-sol93/event-driven-order-processing/actions/runs/47906414377) PR №2 объединён merge-коммитом `0a11f7f`. Локальная main синхронизирована, feature-ветки сохранены. В новой ветке добавлены независимые миграции Alembic и SQLAlchemy Core metadata для Orders DB и Payments DB. В каждой БД собственные outbox и processed_events. Фабрики SQLAlchemy Async создают ограниченный пул и выдают новую сессию на единицу работы. Qwen через Aider подготовила обе схемы и фабрики. Codex исправил импорты, ограничения и значения по умолчанию, затем проверил сгенерированные миграции.

**Файлы.** migrations/, src/order_service/persistence.py, src/payment_service/persistence.py, tests/test_persistence.py, tests/test_text_files.py, integration_tests/test_persistence_postgres.py, README.md, ARCHITECTURE.md, ADR-0006 и PROGRESS.md.

**Проверки.**

- На Windows прошли Ruff check, Ruff format, строгий mypy и 27 базовых тестов. Покрыты 57 из 57 исполняемых строк и 4 из 4 ветвлений.
- 10 интеграционных тестов прошли на реальных PostgreSQL и Kafka. Для каждой БД подтверждены upgrade, downgrade и повторный upgrade, отсутствие расхождений по Alembic, сохранение транзакции после коммита и откат всех трёх записей при нарушении уникальности. После принудительного разрыва PostgreSQL-соединения тот же pool выдал рабочее соединение.
- В SQL-режиме Alembic подтверждена независимость скриптов для двух БД. Временный стенд для генерации миграций удалён.

**Коммит.** `feat: add service migrations and async units of work` в `feature/mvp-030-persistence`.

**Следующий шаг.** Ревью PR MVP-030, затем MVP-040 — создание и чтение заказа через FastAPI.

## MVP-030.1 · 2026-12-08 · выполнено

**Результат.** Проверены ограничения PostgreSQL для суммы, валюты, статусов, уникальности платежа, причины отказа, числа попыток и lease outbox. Каждый тест persistence применяет миграции в отдельной временной схеме на общем стенде. Проверка коммита использует идентификаторы конкретных записей. Smoke Kafka пишет в отдельный топик со своей группой потребителя. Отмена задачи после записей, но до коммита, откатывает бизнес-запись, outbox и маркер обработки. Следующая транзакция через тот же пул успешно коммитится. Для MVP-060 запланирована проверка двух конкурентных транзакций одного заказа.

**Файлы.** integration_tests/test_kafka.py, integration_tests/test_persistence_postgres.py, ROADMAP.md и PROGRESS.md.

**Проверки.** Ruff check, Ruff format, mypy и 27 базовых тестов прошли с покрытием 100% строк и ветвлений. Все 32 интеграционных случая прошли в обратном порядке на одном Compose-стенде. Qwen через Aider изолировала Kafka smoke и подготовила черновик теста отмены. Codex заменил ожидание по времени синхронизацией по завершённым SQL-записям. [GitHub Actions](https://github.com/den-sol93/event-driven-order-processing/actions/runs/47948054143) прошёл для последнего HEAD `a3635b1` на Windows и Ubuntu, включая интеграции на Ubuntu.

**Коммит.** `a3635b1` (`test: harden persistence integration coverage`). [PR №3](https://github.com/den-sol93/event-driven-order-processing/pull/3) объединён merge-коммитом `3e45c7d`. Локальная `main` синхронизирована, история сохранена.

**Следующий шаг.** MVP-040 в ветке `feature/mvp-040-order-service`.

## MVP-040 · 2026-12-09 · выполнено

**Результат.** Order Service принимает `POST /orders` и возвращает `201` со статусом `pending_payment` после успешного коммита. `GET /orders/{order_id}` читает сохранённое состояние или возвращает `404`. HTTP-адаптер строго валидирует тело запроса и UUID. Прикладной сценарий генерирует `order_id`, `correlation_id` и `event_id`. PostgreSQL сохраняет заказ и конверт `order.created` в одной транзакции. Для запуска, readiness и записи заказа достаточно Orders DB.

**Файлы.** `src/order_service/{application,repository,http,main}.py`, `tests/test_order_service.py`, `integration_tests/{conftest,test_order_api,test_persistence_postgres}.py`, `pyproject.toml`, `uv.lock`, README.md, ARCHITECTURE.md и PROGRESS.md.

**Проверки.**

- Qwen через Aider подготовила прикладной модуль и адаптер PostgreSQL двумя отдельными задачами. После ревью Codex исправил UTC, типы и границы коммита, подключил HTTP и написал проверки.
- На Windows с Python 3.15.2 прошли `uv sync --locked`, `uv lock --check`, Ruff check, Ruff format, строгий mypy и 51 тест pytest. Покрыты 168 из 168 строк и 8 из 8 ветвлений.
- Все 36 интеграционных тестов прошли на реальных PostgreSQL и Kafka. Новый набор использует отдельный Compose-стенд только с Orders DB. Подтверждены чтение заказа и outbox отдельным соединением после `201`, откат при отказе вставки в outbox и при ошибке на коммите, а также завершение запроса в работе при остановке Uvicorn.

**Коммит.** `e03212e` (`feat: implement transactional order creation and lookup`). Независимое ревью завершилось без блокирующих замечаний. Для последнего HEAD [GitHub Actions](https://github.com/den-sol93/event-driven-order-processing/actions/runs/48161381774) прошёл на Windows и Ubuntu, включая интеграции на Ubuntu. [PR №4](https://github.com/den-sol93/event-driven-order-processing/pull/4) объединён merge-коммитом `b2a15e0`, локальная `main` синхронизирована, история сохранена.

**Следующий шаг.** MVP-050 в ветке `feature/mvp-050-outbox-publisher`.

## MVP-050 · 2026-12-09 · выполнено

**Результат.** Order Service и Payment Service используют общий publisher со своими таблицами outbox. Захват через `FOR UPDATE SKIP LOCKED` коммитит lease до вызова Kafka. Обе операции финализации проверяют токен и срок lease. Отметка отправки следует за ACK, временный сбой планирует повтор с ограниченным backoff, отмена оставляет событие для повторного захвата по истечении lease. Producer использует `acks="all"` и идемпотентность, ключ равен `order_id`. Повтор сохраняет исходные байты конверта и идентификаторы. Семантика между PostgreSQL и Kafka остаётся at least once.

**Файлы.** `src/outbox_publisher/`, `src/order_service/{http,main}.py`, `src/payment_service/main.py`, `pyproject.toml`, тесты Order Service и outbox, README.md, ARCHITECTURE.md, ADR-0002, ADR-0004 и PROGRESS.md.

**Проверки.**

- Qwen через Aider подготовила прикладной модуль, адаптер PostgreSQL и адресную правку README. После ревью Codex скорректировал границы транзакций, проверки lease, таймаут и backoff, подключил producer и обе точки запуска.
- На Windows с Python 3.15.2 прошли `uv sync --locked`, `uv lock --check`, Ruff check, Ruff format, строгий mypy и 73 базовых теста. Покрыты 321 из 321 строки и 38 из 38 ветвлений. Версии зависимостей сохранены.
- Прошли все 45 интеграционных тестов на реальных PostgreSQL и Kafka. Проверены публикация из обеих БД, конкурентный захват и освобождение транзакции перед ожиданием ACK, перенос следующей попытки, таймаут при приостановленном брокере, отмена до и после ACK, перехват истёкшего lease и отказ устаревшему владельцу. Order Service сохранял заказы при включённом publisher и недоступной Kafka.

**Коммит.** `7424748` (`feat: publish outbox events with leased retries`). [GitHub Actions](https://github.com/den-sol93/event-driven-order-processing/actions/runs/48165687741) прошёл для этого HEAD на Windows и Ubuntu, включая интеграции на Ubuntu. [PR №5](https://github.com/den-sol93/event-driven-order-processing/pull/5) уже объединён merge-коммитом `f884d20`.

**Следующий шаг.** MVP-050.1 по замечаниям независимого ревью.

## MVP-050.1 · 2026-12-09 · выполнено

**Результат.** Очистка Kafka producer использует единый дедлайн. Адаптер начинает с публичного `stop()` и при необходимости закрывает внутренний sender, очередь и клиент aiokafka 0.15.0. Отмена передаётся вызывающему коду после очистки. Отправка и очистка по умолчанию занимают соответственно до 5 и 2 секунд при lease 30 секунд. Проверка политики требует, чтобы сумма бюджетов была строго меньше lease. Прогрев Kafka и сценарии таймаута работают в отдельных тестовых топиках. Проверены отказы обеих операций финализации на истёкшем lease до захвата новым владельцем.

**Файлы.** `src/outbox_publisher/{application,kafka,runtime}.py`, `tests/test_outbox_publication.py`, `integration_tests/test_outbox_publisher.py`, ARCHITECTURE.md и PROGRESS.md.

**Проверки.**

- Qwen через Aider подготовила проверку бюджета и черновик изоляции топиков. После ревью Codex скорректировал подготовку топика, завершение producer и тесты отмены.
- На Windows с Python 3.15.2 прошли `uv sync --locked`, `uv lock --check`, Ruff check, Ruff format, строгий mypy и 84 базовых теста. Покрыты 364 из 364 строк и 50 из 50 ветвлений. Версии зависимостей сохранены.
- Прошли все 46 интеграционных тестов на реальных PostgreSQL и Kafka. Подтверждены аварийная очистка при паузе брокера, повторная доставка, недоступность Kafka, конкурентный захват и безопасная финализация lease.

**Коммит.** `36e992a` (`fix: bound Kafka outbox producer cleanup`). Независимое ревью завершено. [GitHub Actions](https://github.com/den-sol93/event-driven-order-processing/actions/runs/48168885814) прошёл для последнего HEAD на Windows и Ubuntu, включая интеграции на Ubuntu. [PR №6](https://github.com/den-sol93/event-driven-order-processing/pull/6) объединён merge-коммитом `a650164`. Локальная `main` синхронизирована, история сохранена.

**Следующий шаг.** MVP-060 в ветке `feature/mvp-060-payment-service`.

## MVP-060 · 2026-12-09 · выполнено

**Результат.** Payment Service валидирует входящие `order.created`, топик и ключ заказа. Асинхронный детерминированный симулятор создаёт результат оплаты. В одной транзакции Payments DB фиксируются входной маркер, платёж и ответное событие outbox с исходными `order_id` и `correlation_id`. Повтор `event_id` использует существующий маркер. При разных событиях одного заказа PostgreSQL допускает одну запись платежа и результата и сохраняет оба входных маркера. Ответ публикует существующий Outbox Publisher.

Consumer группы `payment-service.v1` явно подтверждает смещение конкретной партиции после коммита. При потере владения отменяет попытку подтверждения. После ошибки транзакции или подтверждения новая сессия начинает с сохранённой позиции. Невалидное событие приостанавливает свою партицию и делает readiness отрицательной.

**Файлы.** `src/payment_service/{application,repository,consumer,service}.py`, `pyproject.toml`, `tests/test_payment_service.py`, `integration_tests/test_payment_processing.py`, README.md, ARCHITECTURE.md и PROGRESS.md.

**Проверки.**

- Qwen через Aider подготовила черновики прикладного модуля и PostgreSQL-адаптера. Codex исправил направление зависимостей, атомарные вставки и границы коммита, реализовал управление назначением Kafka и проверки.
- На Windows с Python 3.15.2 прошли `uv sync --locked`, `uv lock --check`, Ruff check, Ruff format, строгий mypy и 103 базовых теста. Покрыты 607 из 607 строк и 72 из 72 ветвлений. Версии зависимостей сохранены.
- Прошли все 53 интеграционных теста на реальных PostgreSQL и Kafka. Новый набор проверяет оба результата и их публикацию, дубликат с подтверждением обоих смещений, конкурентные транзакции, откат при ошибке outbox, реальное перераспределение партиции после коммита БД, повтор после отказа commit offset, блокировку более поздней записи и отмену до коммита с повторной доставкой.

**Коммит.** `6a22fd9` (`feat: process payment events with fenced Kafka offsets`). [GitHub Actions](https://github.com/den-sol93/event-driven-order-processing/actions/runs/48174840111) прошёл для этого HEAD на Windows и Ubuntu, включая интеграции на Ubuntu. [PR №7](https://github.com/den-sol93/event-driven-order-processing/pull/7) объединён merge-коммитом `a1c5194` во время работы над MVP-060.1.

**Следующий шаг.** MVP-060.1 по замечаниям независимого ревью.

## MVP-060.1 · 2026-12-09 · выполнено

**Результат.** Новый Kafka consumer создаётся только после успешного `stop()` предыдущего. В установленном aiokafka 0.15.0 `stop()` выставляет признак закрытия перед ожиданием координатора, fetcher и сетевого клиента, поэтому повторный вызов не подтверждает остановку. При ошибке или истечении монотонного дедлайна в 5 секунд worker передаёт ошибку в lifespan. Readiness остаётся отрицательной, включая поздние callbacks прежнего экземпляра. Внешняя отмена передаётся после ограниченного ожидания остановки.

**Файлы.** `src/payment_service/consumer.py`, `tests/test_payment_service.py`, `integration_tests/test_payment_processing.py`, ARCHITECTURE.md и PROGRESS.md.

**Проверки.**

- Qwen через Aider подготовила черновик остановки. Codex исправил монотонный дедлайн, обработку ошибки и внешней отмены и проверил реализацию по исходникам драйвера.
- На Windows с Python 3.15.2 прошли `uv sync --locked`, `uv lock --check`, Ruff check, Ruff format, строгий mypy и 111 базовых тестов. Покрыты 644 из 644 строк и 82 из 82 ветвлений. Версии зависимостей сохранены.
- Прошли все 54 интеграционных теста на реальных PostgreSQL и Kafka. Новый сценарий задерживает уже сформированный aiokafka запрос commit, передаёт партицию другому участнику и проверяет, что брокер отклоняет старое поколение, драйвер не повторяет запрос, а новый участник подтверждает запись без второго платежа. Подмена внутреннего вызова ограничена тестом.

**Коммит.** `2cf1bcf` (`fix: stop payment consumer on unconfirmed shutdown`). [GitHub Actions](https://github.com/den-sol93/event-driven-order-processing/actions/runs/48178472755) прошёл для этого HEAD на Windows и Ubuntu, включая интеграции на Ubuntu. [PR №8](https://github.com/den-sol93/event-driven-order-processing/pull/8) объединён merge-коммитом `f746af5`. Локальная `main` синхронизирована, история сохранена.

**Следующий шаг.** MVP-070 в ветке `feature/mvp-070-order-payment-results`.

## MVP-070 · 2026-12-09 · завершено

**Результат.** Order Service потребляет `payment.completed` и `payment.failed` из `payments.events.v1` в группе `order-service.v1`. В одной транзакции Orders DB сохраняются маркер `event_id` и переход из `pending_payment` в `paid` или `payment_failed`. Повтор использует существующий маркер. Новый результат для терминального заказа сохраняет статус, а противоречие журналируется с исходным и предлагаемым статусом. Невалидная запись или результат для отсутствующего заказа блокирует только свою партицию. Смещение подтверждается после коммита.

Order Service и Payment Service используют общий Kafka-адаптер для проверки конверта и ключа, управления смещениями и остановки. Order Service запускает consumer и publisher при заданном `KAFKA_BOOTSTRAP_SERVERS`. Готовность HTTP зависит от Orders DB.

**Файлы.** `src/kafka_consumer/`, `src/order_service/{payment_results,result_repository,consumer,http}.py`, `src/payment_service/{consumer,service}.py`, `pyproject.toml`, модульные и интеграционные тесты, README.md, ARCHITECTURE.md, ADR-0004 и PROGRESS.md.

**Проверки.**

- Qwen через Aider подготовила прикладной модуль и PostgreSQL-адаптер. Codex исправил проверку повтора по `event_id`, транзакционную границу и реализацию PostgreSQL `ON CONFLICT`.
- На Windows с Python 3.15.2 прошли `uv sync --locked`, `uv lock --check`, Ruff check, Ruff format, строгий mypy и 122 базовых теста. Покрыты 751 из 751 строки и 94 из 94 ветвлений. Версии зависимостей сохранены.
- Прошли все 59 интеграционных тестов на реальных PostgreSQL и Kafka. Подтверждены оба перехода, повторная доставка, оба направления позднего противоречащего результата, откат маркера при ошибке UPDATE и блокировка невалидного конверта, неверного ключа и отсутствующего заказа. Соседняя партиция продвигается при заблокированной записи, а повторное подключение снова видит эту запись.

**Коммит.** `c139844` (`feat: apply payment results to orders`). [GitHub Actions](https://github.com/den-sol93/event-driven-order-processing/actions/runs/48260236132) прошёл для этого HEAD на Windows и Ubuntu. [PR №9](https://github.com/den-sol93/event-driven-order-processing/pull/9) объединён merge-коммитом `35cd2c8`. Локальная `main` синхронизирована.

**Следующий шаг.** MVP-080 в ветке `feature/mvp-080-compose-runtime`.

## MVP-080 · 2026-12-09 · завершено

**Результат.** `docker compose up --build -d --wait` собирает образ, применяет миграции, создаёт топики и ждёт готовности двух сервисов. Для запуска Order Service достаточно Orders DB и её миграции. Сервисы используют общий lifecycle с `TaskGroup`, эндпоинты `/health` и `/ready`, JSON-логи и ограниченное завершение работы по SIGTERM.

**Файлы.** `compose.yaml`, `Dockerfile`, `.dockerignore`, `.env.example`, `src/service_runtime/`, точки запуска обоих сервисов, общие адаптеры Kafka, `integration_tests/test_compose_services.py` и модульные тесты. README содержит команды для проверяющего, локальные инструкции и настройки Aider перенесены в `docs/development.md`. Уточнены ARCHITECTURE.md и ADR-0003/0004.

**Проверки.**

- Qwen через Aider в формате `diff` подготовила черновики правил Docker-контекста и руководства разработчика. Codex проверил и довёл их до рабочего результата.
- На Windows прошли `uv sync --locked`, `uv lock --check`, Ruff check, Ruff format, строгий mypy и 132 базовых теста. Покрыты 845 из 845 строк и 120 из 120 ветвлений. `docker compose config --quiet` и `git diff --check` прошли.
- Прошёл набор из 61 интеграционного теста с реальными PostgreSQL и Kafka. Холодный сценарий проверяет readiness, HTTP 201, заказ и неопубликованную запись outbox отдельным подключением и переход того же заказа в терминальный статус после старта Kafka. Сценарий SIGTERM удерживает активные записи Order Service и Payment Service блокировками PostgreSQL, наблюдает сигнал по JSON-логам и проверяет завершение операций и восстановление после перезапуска.
- Ручной прогон с остановленной Kafka и отсутствующим `kafka-init` вернул `200` для readiness и `201` для заказа `1702849d-9155-4abc-9d46-0155c0b2f0ae`. Отдельное соединение `psql` увидело `pending_payment` и пустой `published_at`. После старта Kafka и Payment Service тот же SQL-запрос вернул `paid` и заполненный `published_at`. Оба сервиса записали завершение lifespan при остановке.

**Коммит.** `d570780` (`feat: run order and payment services with compose`). [GitHub Actions](https://github.com/den-sol93/event-driven-order-processing/actions/runs/48264591623) прошёл на Windows и Ubuntu для этого HEAD. [PR №10](https://github.com/den-sol93/event-driven-order-processing/pull/10) объединён merge-коммитом `4182b49`, локальная `main` синхронизирована.

**Следующий шаг.** MVP-090 в ветке `feature/mvp-090-failure-recovery`.

## MVP-090 · 2026-12-09 · завершено

**Результат.** Матрица FAIL-01–FAIL-06 воспроизводится в тестах на реальных PostgreSQL и Kafka. [Руководство по восстановлению](docs/recovery.md) содержит команды, наблюдения по данным и смещениям, диагностику заблокированной партиции и проверку восстановления. JSON-логи сохраняют тип исключения и кадры стека, а ошибки транзакции и подтверждения смещений сохраняют контекст события.

**Файлы.** `docs/recovery.md`, README.md, ARCHITECTURE.md, `src/service_runtime/http.py`, `src/kafka_consumer/consumer.py`, модульный тест форматтера и интеграционные сценарии Compose, payment worker и применения результата к заказу.

**Проверки.**

- Qwen через Aider в формате `diff` подготовила изменение JSON-форматтера. При ревью уточнены типы, формат кадров без исходного текста и LF. Руководство подготовлено после сверки тестов.
- Прошли `uv sync --locked`, `uv lock --check`, Ruff check, Ruff format, строгий mypy, 133 базовых и 65 интеграционных тестов. Покрыты 851 из 851 строки и 122 из 122 ветвлений. `docker compose config --quiet` и `git diff --check` прошли.
- Интеграции проверяют холодный и горячий отказ Kafka, принудительное завершение publisher после ACK и принудительное завершение Payment worker по обе стороны коммита. Существующие проверки дубликата, трёх атомарных откатов и остановки по SIGTERM переиспользованы. Сценарий SIGTERM дополнительно проверяет освобождение соединений PostgreSQL и восстановление pending outbox.
- Для заблокированной партиции подтверждены координаты из лога, повторная блокировка без ремонта и обработка исходной и следующей записи после восстановления отсутствующего заказа.
- Первый Ubuntu CI выявил гонку в тесте SIGTERM: уже начатый захват outbox мог опубликовать второй заказ до выхода. Тестовое расписание outbox теперь удерживает вторую запись до перезапуска, после которого проверяются `published_at` и терминальные статусы.

**Коммиты.** `dd82c43` и `9a49ae0`. [GitHub Actions PR №11](https://github.com/den-sol93/event-driven-order-processing/actions/runs/48363089430) прошёл на Windows и Ubuntu для HEAD `9a49ae0`. [PR №11](https://github.com/den-sol93/event-driven-order-processing/pull/11) объединён merge-коммитом `0e006d6`, локальная `main` синхронизирована.

**Следующий шаг.** MVP-100 в ветке `feature/mvp-100-release-verification`.

## MVP-100 · 2026-12-09 · завершено

**База проверки.** Отдельный `git clone --branch main` с GitHub, `git switch --detach 0e006d6`, пустой вывод `git status --porcelain` до и после проверки. Локальный прогон выполнен на Windows, CPython 3.15.2 и Docker Engine в режиме Linux-контейнеров.

**Запуск по README.** Прошли `docker compose config --quiet` и `docker compose up --build -d --wait`. Миграции и инициализатор топиков завершились с кодом 0. Оба `GET /ready` вернули готовность. Команды для проверенного заказа и остановки стенда

```text
curl -i --json '{"amount_minor":1250,"currency":"RUB"}' http://127.0.0.1:8000/orders
curl -i http://127.0.0.1:8000/orders/75c2ba60-1595-4804-a30b-7ef4435c5a5a
docker compose down
```

Для PowerShell использован `curl.exe`. POST вернул `201 pending_payment`, последующий GET — `200 paid`. Идентификаторы заказа и корреляции совпали, `down` завершился успешно.

**Базовые проверки и матрица.**

```text
uv python install
uv sync --locked
uv lock --check
uv run --no-sync --offline --no-python-downloads python scripts/verify.py
uv run --no-sync --offline --no-python-downloads python -m pytest -q -rA integration_tests
```

Прошли Ruff check, Ruff format, строгий mypy и 133 базовых теста. Покрыты 851 из 851 строки и 122 из 122 ветвлений. Прошли 65 интеграционных тестов с реальными PostgreSQL и Kafka.

| Сценарий | Результат в чистом checkout |
| --- | --- |
| FAIL-01 | Холодный и горячий отказ Kafka, `201` и неопубликованный outbox во время отказа, терминальный статус того же заказа после восстановления |
| FAIL-02 | Две доставки, два подтверждённых смещения, один платёж и один результат для дубликата |
| FAIL-03 | Принудительное завершение после ACK, повтор после истечения lease с исходным событием и единственный платёж |
| FAIL-04 | Принудительное завершение до коммита и после него, повтор и обработка накопившегося заказа |
| FAIL-05 | Откат создания заказа, обработки платежа и применения результата, успешная следующая попытка |
| FAIL-06 | SIGTERM с работой в полёте, выполненные записи, закрытые соединения PostgreSQL и публикация ожидавшего outbox после перезапуска |

Для отдельных прогонов используй команды из [руководства по восстановлению](docs/recovery.md). Там же описана проверка блокировки и возобновления обработки партиции.

**Порог покрытия.** В отдельной копии команда `python -m pytest -q --cov --cov-report=json:<временный_файл>` в том же окружении дважды вернула код 1 при 133 успешных тестах. Первый контроль добавлял одну исполняемую строку в неимпортируемый модуль `src/`: одна пропущенная строка, ноль пропущенных ветвей. Второй вводил непроверенный переход вокруг уже исполняемой строки: ноль пропущенных строк, одна пропущенная ветвь. Временные изменения удалены. Отчёт размещён вне рабочей копии, чтобы тест формата файлов проверял только файлы проекта.

**GitHub Actions.** `Checks` запускается по `pull_request` и по `push` в `main`. Windows и Ubuntu выполняют установку из lock-файла, Ruff check и format, строгий mypy и pytest с порогом 100% строк и ветвлений. На Ubuntu дополнительно выполняются реальные интеграции. [Запуск на main](https://github.com/den-sol93/event-driven-order-processing/actions/runs/48366275929) успешно прошёл для merge-коммита `0e006d6` на обеих системах.

**Аудит материалов.** Gitleaks 8.30.1 выполнен локально в контейнере с отключённой сетью и доступом к клону только для чтения. Команда внутри контейнера `gitleaks git --log-opts="--all --full-history -m" --redact=100 --no-banner /repo` проверила 28 доступных коммитов и не обнаружила секретов. `git rev-list --all` и `git grep -I -l -E` по деревьям коммитов не дали совпадений по машинным путям Windows, Linux и WSL. `git ls-files` и `git ls-files -ci --exclude-standard` подтвердили отсутствие локальных файлов секретов и профилей. Учётные данные в `.env.example` демонстрационные.

**Сверка второго аудита.** Первый набор из 28 коммитов относится к клону `0e006d6`. Второй набор из 29 коммитов включает документационный HEAD PR №12 `2554a78`. Оба сохранённых клона повторно проверены теми же командами без обновления ссылок. Gitleaks вернул `no leaks found` в обоих прогонах, поиск машинных путей дал ноль совпадений. Разница соответствует одному дополнительному коммиту.

**Изменения.** Qwen через Aider в формате `diff` подготовила шаг получения чистого checkout для README. После ревью уточнены формулировки и проверены команды. Состав CI и порог покрытия подтверждены фактическими прогонами. Версии зависимостей сохранены.

**Коммит.** `2554a78`. [GitHub Actions PR №12](https://github.com/den-sol93/event-driven-order-processing/actions/runs/48368564976) прошёл для этого HEAD на Windows и Ubuntu. [PR №12](https://github.com/den-sol93/event-driven-order-processing/pull/12) объединён merge-коммитом `fba7f18`. Локальная `main` синхронизирована, [CI merge-коммита](https://github.com/den-sol93/event-driven-order-processing/actions/runs/48375164480) прошёл на обеих системах.

**Следующий шаг.** MVP-110 в ветке `feature/mvp-110-defense-materials`.

## MVP-110 · 2026-12-09 · материалы защиты подготовлены

**Результат.** [Конспект защиты](docs/defense.md) описывает путь заказа, транзакционные границы и условия at least once. [Демо](docs/demo.md) показывает обычный заказ и горячий отказ Kafka, включает снимок Orders DB, проверку исходной записи Kafka и позицию группы `payment-service.v1`.

**Файлы.** `docs/defense.md`, `docs/demo.md`, `scripts/defense-demo.ps1`, README.md и PROGRESS.md. Qwen через Aider в формате `diff` подготовила конспект. На ревью уточнены окна отказа до и после ACK и коммита, а также доказательства демо.

**Проверки.**

- `pwsh -NoProfile -File scripts/defense-demo.ps1` выполнена на Windows с реальными PostgreSQL и Kafka в Docker. Обычный заказ прошёл от `201 pending_payment` до `200 payment_failed`. Для заказа `e802d19e-43a8-4382-b27e-13c376066fe2` при остановленной Kafka readiness вернула `200`, POST вернул `201`, отдельное соединение увидело заказ и outbox с пустым `published_at`. После запуска Kafka тот же заказ стал `paid`, `published_at` заполнился. Исходный `event_id` прочитан в партиции 1 на offset 1. Позиция группы перешла с 1 на 2.
- Зафиксированы условия и клиентские замеры одного прогона. Обычный POST до первого терминального GET занял 618 мс. Команда запуска Kafka до первого терминального GET заняла 11,898 с, включая проверку готовности Docker.
- Прошли проверка синтаксиса PowerShell, `uv sync --locked`, `uv lock --check`, Ruff check, Ruff format, строгий mypy, 133 базовых теста со 100% покрытия строк и ветвлений, `docker compose config --quiet` и `git diff --check`.
- Повторно подтверждены оба аудита MVP-100 на 28 и 29 коммитах. Сверка и команды записаны в разделе MVP-100.

**Коммит.** Ветка `feature/mvp-110-defense-materials`.

**Следующий шаг.** Ревью материалов. Слияние PR и изменение видимости репозитория требуют отдельных решений владельца.
