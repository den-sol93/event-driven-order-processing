# Воспроизведение отказов и восстановление

Запусти Docker Engine в режиме Linux-контейнеров. Из корня проекта установи зависимости и выполни интеграционные проверки.

```text
uv sync --locked
uv run --no-sync --offline --no-python-downloads python -m pytest -q integration_tests
```

Команды ниже подходят для PowerShell 7 и Linux. Тесты выделяют собственные Compose-проекты, схемы PostgreSQL и, где нужно, топики и группы Kafka. Аварийное завершение процессов синхронизируется через канал, который получает сигнал после достижения контрольной точки. Сценарий SIGTERM синхронизируется по блокировкам PostgreSQL и логам. Все ожидания ограничены.

## FAIL-01. Брокер недоступен при старте или при создании заказа

```text
uv run --no-sync --offline --no-python-downloads python -m pytest -q integration_tests/test_compose_services.py::test_order_accepts_request_and_recovers_after_broker_outage
```

- `cold-start` останавливает Kafka до запуска Order Service. Инициализатор топиков отсутствует. `running-stack` сначала ждёт готовности обоих сервисов, затем останавливает Kafka.
- В обоих случаях `/ready` отвечает `200`, а `POST /orders` возвращает `201`. Раздельное SQL-соединение видит заказ в `pending_payment` и его `order.created` с пустым `published_at`. Идентификаторы события, заказа и корреляции совпадают с данными заказа и outbox.
- После запуска Kafka тот же заказ достигает `paid` или `payment_failed`, `published_at` заполняется. Идентификатор контейнера Order Service остаётся прежним.

Ручной холодный запуск описан в [README](../README.md#холодный-старт-без-kafka). Для варианта с работающим стендом выполни `docker compose up --build -d --wait`, затем `docker compose stop kafka`. Проверь readiness, создай заказ и сделай SQL-запросы из README. Подними брокер командой `docker compose up -d --wait kafka` и повтори GET и SQL для исходного заказа.

## FAIL-02. Дубликат события

```text
uv run --no-sync --offline --no-python-downloads python -m pytest -q integration_tests/test_payment_processing.py::test_payment_results_and_duplicate_offsets
```

Тест дважды пишет один конверт в одну Kafka-партицию и проверяет подтверждённое смещение после каждой записи. Для дублированного `event_id` сохраняются один платёж, один входной маркер и один исходящий результат. Следующий уникальный заказ обрабатывается, а Kafka получает ровно два результата для двух разных заказов.

## FAIL-03. Publisher убит после ACK

```text
uv run --no-sync --offline --no-python-downloads python -m pytest -q integration_tests/test_payment_processing.py::test_killed_publisher_after_ack_replays_identical_event_with_one_payment
```

Дочерний publisher получает реальный ACK и сообщает о входе в операцию финализации. Тест принудительно завершает процесс до её записи в PostgreSQL. В Kafka есть первая доставка, в Orders DB `published_at` пуст и действующий lease защищает запись. Тест переводит время окончания lease в текущее время PostgreSQL, чтобы воспроизвести истечение без ожидания. Новый publisher отправляет те же байты и ключ в ту же партицию на более позднем смещении, затем заполняет `published_at` и очищает lease. Payment consumer подтверждает обе записи. В Payments DB остаются один платёж, один исходящий результат и один маркер.

## FAIL-04. Payment Service убит и запущен снова

```text
uv run --no-sync --offline --no-python-downloads python -m pytest -q integration_tests/test_payment_processing.py::test_killed_payment_worker_replays_and_drains_backlog
```

Тест запускает Payment worker в отдельном процессе и принудительно завершает его в одном из двух окон. `before-commit` удерживает уже выполненные SQL-записи внутри транзакции. Отдельное соединение видит ноль платежей, маркеров и результатов до и после завершения процесса. `after-commit` удерживает worker после коммита до отправки Kafka offset. Видны по одной строке каждого вида. В обоих окнах подтверждённое смещение отсутствует. Новый consumer начинает с первой записи, после обработки подтверждает её offset плюс один и затем подтверждает накопившийся заказ. В окне после коммита идентификатор ранее сохранённого результата остаётся прежним. Итог для двух заказов — два платежа, два маркера и два результата.

## FAIL-05. Атомарный откат

```text
uv run --no-sync --offline --no-python-downloads python -m pytest -q integration_tests/test_order_api.py::test_outbox_failure_rolls_back_order integration_tests/test_payment_processing.py::test_outbox_error_rolls_back_and_keeps_earlier_offset integration_tests/test_order_payment_results.py::test_failed_status_update_rolls_back_marker_and_leaves_result_for_replay
```

| Транзакция | Наблюдение при сбое | Подтверждение после снятия отказа |
| --- | --- | --- |
| Создание заказа | Проверка outbox отклоняет INSERT или коммит. HTTP `500`, другое соединение видит ноль строк в `orders` и `outbox` | Новая попытка возвращает `201`, обе строки видны |
| Обработка заказа | Ограничение outbox отклоняет результат. Платёж, маркер и результат отсутствуют. Более поздняя запись той же партиции ждёт | Consumer сначала подтверждает раннюю запись после коммита, затем позднюю. Обе имеют полный набор строк |
| Применение платежа | Ограничение таблицы заказов отклоняет UPDATE. Статус остаётся `pending_payment`, маркер отсутствует, offset прежний | Повтор доставляет тот же результат, фиксирует `paid` и маркер, затем подтверждает offset плюс один |

## FAIL-06. SIGTERM с работой в полёте

```text
uv run --no-sync --offline --no-python-downloads python -m pytest -q integration_tests/test_compose_services.py::test_compose_one_command_and_sigterm_drains_active_work
```

Тест блокировками PostgreSQL удерживает запись платежа и второй HTTP POST, находит ожидающие INSERT в `pg_locks` и подаёт SIGTERM через `docker compose stop order-service payment-service`. После записи `Shutting down` от обоих сервисов снимает блокировки. Тестовый триггер назначает публикацию второй записи outbox на будущее. HTTP возвращает `201`, начатый платёж и его outbox сохранены. Оба процесса записывают `Application shutdown complete.` и завершаются до 20 секунд. Соединения, на которых ждали INSERT, исчезают из `pg_stat_activity`. У второго заказа остаётся неопубликованный outbox. Тест снимает триггер, делает запись доступной для захвата и перезапускает сервисы. После этого `published_at` заполняется и оба заказа достигают терминального статуса.

## Заблокированная партиция

| Группа | Входной топик | Сервис Compose |
| --- | --- | --- |
| `payment-service.v1` | `orders.events.v1` | `payment-service` |
| `order-service.v1` | `payments.events.v1` | `order-service` |

1. Найди запись с `action="Event blocked its partition"` в выводе `docker compose logs --no-log-prefix order-service payment-service`. Выпиши сервис, `topic`, `partition`, `offset` и `reason`. Сохрани `order_id`, `event_id` и `correlation_id`, если конверт удалось разобрать. Payment Service отдаёт `503` на `/ready` при блокировке. Для Order Service этот probe отражает способность принимать заказы, поэтому блокировку отслеживай по логу и смещению группы.
2. Опиши состояние группы и проверь нужную строку `TOPIC/PARTITION`. Подставь значения без угловых скобок.

   ```text
   docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --group "<group>" --describe
   docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic "<topic>" --partition "<partition>" --offset "<offset>" --max-messages 1 --timeout-ms 5000 --property print.partition=true --property print.offset=true --property print.key=true --property print.value=false
   ```

   `CURRENT-OFFSET` — следующая позиция для чтения. Она не пересекает проблемную запись. Если группа ещё ничего не подтвердила в этой партиции, значение может быть пустым или `-`. Команда чтения назначает одну партицию без прикладной группы. Сверь фактически прочитанный offset с логом. Если запись уже истекла по retention, зафиксируй доступный диапазон и восстанови недостающие данные из надёжного источника прежде, чем считать обработку полной.
3. При исправимой причине восстанови требуемое состояние из авторитетного источника. Например, восстанови отсутствующий заказ с тем же `order_id` и `correlation_id`. Перезапусти затронутый сервис, чтобы новое назначение сняло локальную паузу и перечитало запись с подтверждённой позиции. Для неизменяемого невалидного конверта или ключа сохрани координаты и исходную запись, согласуй исправленное событие или компенсацию. Автоматического пропуска или карантина в MVP нет.
4. После восстановления повтори `--describe`. `CURRENT-OFFSET` нужной партиции должен стать больше проблемного offset и пройти следующую корректную запись. Проверь маркер `processed_events` и итог заказа или платежа через отдельное соединение. Соседние партиции могут обрабатываться всё время. Повторный запуск без устранения причины снова блокирует тот же offset.

Если принято решение исключить неисправимую запись, это отдельное операторское вмешательство. Останови всех участников нужной группы и дождись состояния `Empty` (`--describe --state`). Выполни предварительный расчёт только для `<topic>:<partition>`, выставив `<next-offset>` равным проблемному offset плюс один. Перед исполнением сверь, что расчёт затрагивает ровно одну партицию, а предыдущие записи обработаны. Если нужен другой offset, сначала разберись с более ранними записями. После согласования компенсации ту же команду с `--execute` вместо `--dry-run` выполняет оператор. Затем запусти сервис и проверь прохождение следующих записей по шагу 4.

```text
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --group "<group>" --topic "<topic>:<partition>" --reset-offsets --to-offset "<next-offset>" --dry-run
```

Автоматическая проверка ниже доказывает блокировку, продвижение соседней партиции и повторную блокировку после подключения. Случай `unknown-order` дополнительно восстанавливает недостающую строку и проверяет прохождение проблемной и следующей записи без изменения групповой позиции вручную.

```text
uv run --no-sync --offline --no-python-downloads python -m pytest -q integration_tests/test_payment_processing.py::test_invalid_record_blocks_only_its_partition integration_tests/test_order_payment_results.py::test_invalid_result_blocks_its_partition_without_advancing_offset
```
