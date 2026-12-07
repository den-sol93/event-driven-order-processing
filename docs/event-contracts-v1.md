# Контракты событий v1

| Событие | Топик Kafka | Payload |
| --- | --- | --- |
| `order.created` | `orders.events.v1` | `amount_minor`, `currency` |
| `payment.completed` | `payments.events.v1` | `payment_id` |
| `payment.failed` | `payments.events.v1` | `payment_id`, `reason_code` |

Ключ Kafka — строковое представление `order_id` в ASCII. Значение — JSON в UTF-8. Все поля конверта обязательны. `event_id`, `order_id`, `correlation_id` и `payment_id` передаются строками UUID. `occurred_at` передаётся строкой ISO 8601 с нулевым смещением UTC. Для всех событий v1 `schema_version` — целое число 1.

```json
{
  "event_id": "60413702-f8c4-4a81-83e4-d7ce66286fd4",
  "event_type": "order.created",
  "schema_version": 1,
  "occurred_at": "2026-12-07T12:00:00Z",
  "order_id": "9ad6d99b-8371-4ad0-8d94-8bbe5a350ef1",
  "correlation_id": "d3752e73-e78a-4bdb-ae1d-08c274f2fdf6",
  "payload": {
    "amount_minor": 129900,
    "currency": "RUB"
  }
}
```

`amount_minor` — положительное целое, не превышающее максимум PostgreSQL `bigint` (9 223 372 036 854 775 807). Валюты v1 — `RUB`, `USD` и `EUR`.

Payload для `payment.completed`.

```json
{"payment_id":"1edc80a7-6c8c-46ea-afc5-458fad324e8d"}
```

Payload для `payment.failed`.

```json
{"payment_id":"1edc80a7-6c8c-46ea-afc5-458fad324e8d","reason_code":"payment_declined"}
```

`reason_code` содержит от 1 до 64 строчных латинских букв, цифр или подчёркиваний. Первый символ — буква. При создании события результата назначается собственный `event_id`, `order_id` и `correlation_id` наследуются от заказа. При повторной публикации сохраняется исходный конверт.

Декодер отклоняет неизвестные типы, версии, дополнительные поля и значения неверных типов. Для изменений схемы, несовместимых с v1, требуется новая версия контракта и согласованный переход издателей и потребителей. [Архитектура MVP](../ARCHITECTURE.md)
