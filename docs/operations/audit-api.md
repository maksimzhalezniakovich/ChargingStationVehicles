# Audit API

Read-only сервис на порту 8084: агрегаты из ClickHouse и справочник станций из
PostgreSQL. Запись невозможна.

## Endpoint'ы

| Метод | Путь | Назначение |
|---|---|---|
| `GET` | `/v1/aggregates` | Агрегаты с фильтрами |
| `GET` | `/v1/aggregates/export.csv` | CSV-выгрузка с теми же фильтрами |
| `GET` | `/v1/stations` | Станции и коннекторы из реестра |
| `GET` | `/v3/api-docs` | OpenAPI |
| `GET` | `/swagger-ui.html` | Swagger UI |

### Параметры `/v1/aggregates`

| Параметр | По умолчанию | Описание |
|---|---|---|
| `granularity` | `day` | `hour`, `day`, `week`, `month` |
| `station_id` | — | Точный идентификатор станции |
| `connector_id` | — | Точный идентификатор коннектора |
| `from` | `to - 30 дней` | ISO-8601 instant или дата (начало суток) |
| `to` | сейчас | ISO-8601 instant или дата (начало следующих суток) |
| `metrics` | набор по умолчанию | Список через запятую |
| `page` | `0` | Номер страницы |
| `size` | `100` | Размер страницы, максимум 1000 |

Диапазон зависит от гранулярности: `hour` — 31 день, `day` — 366 дней,
`week`/`month` — 3 года.

Доступные метрики:

```text
event_count, voltage_sum_v, voltage_count, voltage_avg_v,
voltage_min_v, voltage_max_v, temperature_sum_c, temperature_count,
temperature_avg_c, temperature_max_c, energy_kwh_sum,
fast_charge_count, session_count, session_ids
```

`voltage_avg_v` и `temperature_avg_c` считаются из сумм и счётчиков, поэтому
корректны и для недельных/месячных роллапов.

### Пример

```bash
curl "http://localhost:8084/v1/aggregates?granularity=day&station_id=ST-000001&from=2026-12-01&to=2026-12-08&metrics=event_count,energy_kwh_sum"

curl -o aggregates.csv \
  "http://localhost:8084/v1/aggregates/export.csv?granularity=month&from=2026-01-01&to=2027-01-01"

curl "http://localhost:8084/v1/stations?status=ACTIVE&size=2"
```

Ответ:

```json
{
  "granularity": "day",
  "from": "2026-12-01T00:00:00Z",
  "to": "2026-12-08T00:00:00Z",
  "metrics": ["event_count", "energy_kwh_sum"],
  "page": 0,
  "size": 100,
  "has_more": false,
  "items": [
    {
      "station_id": "ST-000001",
      "connector_id": "CCS-01",
      "window_start": "2026-12-01T00:00:00Z",
      "window_end": "2026-12-02T00:00:00Z",
      "event_count": 86400,
      "energy_kwh_sum": 1234.5
    }
  ]
}
```

## Ошибки

| Код | Причина |
|---|---|
| `400` | Неизвестная гранулярность/метрика, неверный диапазон, некорректная дата, превышен лимит |
| `502` | ClickHouse недоступен, таймаут или вернул ошибку |
| `500` | Внутренняя ошибка сервиса |

## Read-only доступ

Пользователь ClickHouse создаётся init-скриптом
`docker/clickhouse/init/002-audit-user.sql`:

```sql
CREATE USER IF NOT EXISTS audit IDENTIFIED BY 'audit';
GRANT SELECT ON telemetry.* TO audit;
```

На существующем volume init-скрипт не выполняется. Применить вручную:

```bash
docker compose exec -T clickhouse clickhouse-client --user default --password charging --multiquery \
  < docker/clickhouse/init/002-audit-user.sql
```

Пароль локального стенда — `audit`; init-скрипт создаёт пользователя с этим
паролем. В production пароль нужно сменить отдельно
(`ALTER USER audit IDENTIFIED BY ...`) и задать те же значения в
`AUDIT_CLICKHOUSE_USER` / `AUDIT_CLICKHOUSE_PASSWORD`.

## Безопасность и лимиты

- `station_id`, `connector_id`, `from`, `to` передаются в ClickHouse как
  `param_*`-параметры
- метрики выбираются только из whitelist;
- `max_execution_time` — 30 секунд, HTTP-таймаут — 30 секунд;
- `max_result_bytes` (512 МиБ) и `max_memory_usage` (1 ГиБ) ограничивают объём
  ответа и память запроса — защита от OOM на широких запросах;
- `wait_end_of_query=1`: ошибка ClickHouse после начала выполнения возвращается
  со статусом non-200, а не как оборванный `200`;
- экспорт ограничен `AUDIT_MAX_EXPORT_ROWS` (по умолчанию 1 000 000 строк);
  при усечении последняя строка CSV содержит `# WARNING: export truncated ...`;
- каждый запрос к `/v1/*` пишется в лог:

```text
audit request method=GET path=/v1/aggregates query=... status=200 duration_ms=12 remote=...
```

Если задан `AUDIT_API_KEY`, все запросы к `/v1` требуют `X-API-Key` с этим
значением; сравнение идёт за постоянное время. Rate limit включается
`AUDIT_RATE_LIMIT_RPS` (0 — выключен) и `AUDIT_RATE_LIMIT_BURST`: token bucket на
клиентский IP, при превышении — `429` и `Retry-After: 1`.

## Проверка

```bash
./gradlew :audit-api:bootRun
curl http://localhost:8084/actuator/health
curl http://localhost:8084/v3/api-docs
./gradlew :audit-api:test
```

Тест поднимает ClickHouse и PostgreSQL через Testcontainers и проверяет фильтры,
пагинацию, CSV, справочник станций, OpenAPI и невозможность записи под `audit`.
