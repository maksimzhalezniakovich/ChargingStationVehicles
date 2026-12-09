# ClickHouse: raw и агрегаты

ClickHouse — read side платформы. Сырые события живут 7 дней, агрегаты — 3 года.
Запись выполняет `clickhouse-loader`, чтение — Audit API и BI.

## Схема

Источник DDL: `clickhouse-loader/src/main/resources/schema/clickhouse.sql`.
Загрузчик применяет её при старте (`CREATE TABLE IF NOT EXISTS`), поэтому схема
работает и на чистом volume, и на существующей базе.

| Таблица | Движок | Партиции | Сортировка | TTL |
|---|---|---|---|---|
| `raw_events` | `ReplacingMergeTree(version)` | `toDate(event_ts)` | `station_id, event_ts, event_id` | 7 дней |
| `agg_hourly` | `ReplacingMergeTree(version)` | `toYYYYMM(window_start)` | `station_id, connector_id, window_start` | 3 года |
| `agg_daily` | `ReplacingMergeTree(version)` | `toYYYYMM(window_start)` | `station_id, connector_id, window_start` | 3 года |
| `agg_weekly` | `ReplacingMergeTree(version)` | `toYYYYMM(period_start)` | `station_id, connector_id, period_start` | 3 года |
| `agg_monthly` | `ReplacingMergeTree(version)` | `toYYYYMM(period_start)` | `station_id, connector_id, period_start` | 3 года |
| `ingest_audit` | `MergeTree` | `toYYYYMM(recorded_at)` | `topic, partition, recorded_at` | 90 дней |

`version` для raw — время ingestion в миллисекундах, для hourly/daily — конец окна.
Дубликаты с одинаковым ключом схлопываются при merge; запросы с `FINAL` видят
актуальную строку сразу.

`ingest_audit` — журнал батчей: `loader`, `topic`, `partition`, `last_offset`,
`batch_rows`, `inserted_rows`, `status`, `error`, `recorded_at`. Строка пишется
на каждую партицию батча, `inserted_rows` считается по этой партиции отдельно;
при ошибке вставки в ней `0`.

## Загрузчик

`clickhouse-loader` (порт 8085) — Kafka consumer с ручным подтверждением offset'а:

1. Получает батч (`max.poll.records`, по умолчанию 2000).
2. Парсит JSON в `RawEventRow` / `AggregateRow`, отбрасывает битые записи
   и считает `clickhouse.loader.parse_errors`.
3. Дедуплицирует батч по ключу ClickHouse: `(station_id, event_ts, event_id)` для
   raw и `(station_id, connector_id, window_start)` для агрегатов.
4. Вставляет одной HTTP-операцией `INSERT ... FORMAT JSONEachRow`.
5. Пишет строку в `ingest_audit`.
6. Только после этого подтверждает offset.

При ошибке ClickHouse батч повторяется бесконечно (интервал 1 секунда), offset
не подтверждается, пока вставка не удастся. Фиксированное число попыток в
batch-listener привело бы к «Records discarded» и потере подтверждённых событий.
Повторная вставка безопасна за счёт `ReplacingMergeTree`; постоянная ошибка
строки останавливает партицию до исправления данных.

Неразобранные записи (битый JSON/контракт) отправляются в `telemetry.dlq`
с topic/partition/offset и не подтверждаются молча.

Метрики:

- `clickhouse.loader.rows{table}` — вставленные строки;
- `clickhouse.loader.parse_errors{table}` — битые записи.

Топики и группа задаются через `CLICKHOUSE_RAW_TOPIC`, `CLICKHOUSE_HOURLY_TOPIC`,
`CLICKHOUSE_DAILY_TOPIC`, `CLICKHOUSE_LOADER_GROUP`.

## Роллапы

Kafka Streams считает только часовые и суточные агрегаты. Недельные и месячные
периоды — календарные, поэтому их строит `RollupJob`:

```sql
INSERT INTO telemetry.agg_weekly
SELECT station_id, connector_id,
       toMonday(window_start) AS period_start,
       toMonday(window_start) + INTERVAL 7 DAY AS period_end,
       sum(event_count), ...,
       arrayDistinct(flatten(groupArray(session_ids))),
       toUInt64(toUnixTimestamp64Milli(now64(3)))
FROM telemetry.agg_daily FINAL
WHERE window_start >= toMonday(now() - INTERVAL 35 DAY)
GROUP BY station_id, connector_id, period_start
```

Граница lookback выравнивается по началу недели/месяца, иначе первый
пересекающий её период считался бы частичным и навсегда заменял полную строку.

Каждый запуск — полный снимок периода. `version` равен времени расчёта, поэтому
более новый снимок заменяет старый, а повторный запуск не удваивает суммы.
Месячный роллап устроен так же, только период — `toStartOfMonth`.

Настройки:

| Переменная | По умолчанию |
|---|---|
| `CLICKHOUSE_DLQ_TOPIC` | `telemetry.dlq` |
| `CLICKHOUSE_ROLLUPS_ENABLED` | `true` |
| `CLICKHOUSE_WEEKLY_LOOKBACK_DAYS` | `35` |
| `CLICKHOUSE_MONTHLY_LOOKBACK_DAYS` | `400` |
| `clickhouse.rollups.interval-ms` | `300000` |

## Проверка

```bash
# Схема
curl.exe -u default:charging "http://localhost:8123/?query=SHOW%20TABLES%20FROM%20telemetry"

# Количество событий без дубликатов
curl.exe -u default:charging "http://localhost:8123/?query=SELECT%20count()%20FROM%20telemetry.raw_events%20FINAL"

# Последние батчи загрузчика
curl.exe -u default:charging "http://localhost:8123/?query=SELECT%20topic,partition,max(last_offset),max(recorded_at)%20FROM%20telemetry.ingest_audit%20GROUP%20BY%20topic,partition"

# Агрегат за неделю
curl.exe -u default:charging "http://localhost:8123/?query=SELECT%20*%20FROM%20telemetry.agg_weekly%20FINAL%20LIMIT%201"
```

Сверка с Kafka: `last_offset` из `ingest_audit` сравнивается с log-end offset
партиции топика. Расхождение означает, что загрузчик отстал или остановлен.

Тесты: `./gradlew :clickhouse-loader:test` — Testcontainers ClickHouse и Kafka,
проверка TTL, дедупликации, роллапов и загрузки из Kafka.
