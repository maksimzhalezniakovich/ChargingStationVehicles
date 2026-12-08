# ADR-0014. Загрузка в ClickHouse отдельным consumer'ом и роллапы из daily

- **Статус:** Accepted
- **Дата:** 2026-12-07
- **Связанные задачи:** #28, #29

## Контекст

Нужно хранить сырые события 7 дней и агрегаты 3 года, уметь переживать
недоступность ClickHouse и сверять, что из Kafka доехало. Kafka Streams уже
отдаёт финальные часовые и суточные агрегаты, но недельные и месячные периоды
календарные и фиксированными окнами Streams не выражаются.

Варианты загрузки: Kafka engine внутри ClickHouse, Kafka Connect sink или
собственный consumer. Роллапы можно строить materialized view на вставке
или пересчитывать из `agg_daily`.

## Решение

### Загрузка

Отдельный сервис `clickhouse-loader`:

- читает `telemetry.raw`, `telemetry.agg.hourly`, `telemetry.agg.daily`;
- вставляет батчи через HTTP `INSERT ... FORMAT JSONEachRow`;
- подтверждает offset только после успешной вставки;
- пишет журнал батчей в `ingest_audit`;
- повторяет неудачную вставку с backoff, offset не коммитит.

Гарантия — at-least-once. Повторная вставка идемпотентна за счёт
`ReplacingMergeTree(version)` и детерминированных ключей.

### Хранение

- `raw_events` — `ReplacingMergeTree(version)`, партиции по дню, TTL 7 дней,
  сортировка `(station_id, event_ts, event_id)`.
- `agg_hourly`, `agg_daily`, `agg_weekly`, `agg_monthly` — `ReplacingMergeTree(version)`,
  партиции по месяцу, TTL 3 года.
- `ingest_audit` — append-only журнал загрузчика, TTL 90 дней.

### Роллапы

`agg_weekly` и `agg_monthly` не считаются materialized view на вставке.
Планировщик загрузчика периодически выполняет `INSERT SELECT` из `agg_daily FINAL`
и вставляет **полный снимок периода**. `version` — время расчёта.

Это даёт:

- корректность при повторной загрузке daily: снимок заменяет строку, а не прибавляется;
- точное объединение `session_ids` через `arrayDistinct(flatten(...))`;
- независимость от порядка и повторности вставок.

## Альтернативы

| Вариант | Почему не выбран |
|---|---|
| Kafka engine + materialized view в ClickHouse | Нет отдельного журнала offset'ов и retry-контроля; дедупликация и replay ложатся на ReplacingMergeTree, но диагностика сложнее |
| Kafka Connect ClickHouse sink | Отдельный Connect-кластер и коннектор; тяжелее в эксплуатации для одного города |
| Прямая запись из Kafka Streams в ClickHouse | Связывает потоковую обработку с БД, усложняет backpressure и тесты |
| Materialized View для weekly/monthly | Повторная загрузка daily удваивает состояния до merge |
| Роллапы только на чтении в Audit API | Дорогие запросы за месяц и отсутствие готовых таблиц для BI |

## Последствия

**Плюсы**

- Контролируемые батчи, retry и журнал сверки.
- Replay и повторная доставка не удваивают данные.
- ClickHouse остаётся простым хранилищем, без потока состояния внутри БД.
- Недельные и месячные агрегаты читаются быстро: это готовые строки.

**Минусы и риски**

- Ещё один сервис и consumer group.
- Загрузка raw создаёт заметный поток в ClickHouse; локально ограничиваемся тестами.
- `ReplacingMergeTree` схлопывает строки при merge, поэтому запросы должны
  учитывать `FINAL` или версии.
- Планировщик роллапов нужно мониторить по логам; отдельных метрик
  `clickhouse.rollups` пока нет.
