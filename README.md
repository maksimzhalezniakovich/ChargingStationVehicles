# ChargingStationVehicles

Платформа приёма, хранения и агрегации телеметрии зарядных станций.

## Архитектура

```text
Станции → HTTP/REST → Ingress + Ingestion → Kafka (durable inbox) → Kafka Streams → ClickHouse → Audit API / BI
                                                                   ↘ clickhouse-loader ↗
```

- Средний поток: **1500 rps**, около **129,6 млн событий в сутки**.
- Гарантия: at-least-once + идемпотентность по `event_id`; `202` только после `acks=all`.
- Kafka: RF=3, `min.insync.replicas=2`, 7 дней хранения сырых событий (production).
- ClickHouse: сырые события 7 дней, агрегаты 3 года.
- PostgreSQL: реестр станций, коннекторов, операторов и API-ключей.
- CQRS: путь записи отделён от read-only Audit API и BI.
- Агрегация: **Kafka Streams** (Flink не используется).

Подробности и обоснование выбора технологий — в [ADR](docs/adr/README.md).

## Модули

| Модуль | Назначение | Порт |
|---|---|---|
| `contracts` | Модель события, JSON Schema, валидатор | — |
| `station-publisher` | Эмулятор парка станций и надёжная отправка | 8081 |
| `ingress-service` | Приём, валидация, Kafka producer, реестр | 8082 |
| `streams-aggregator` | Kafka Streams: дедупликация и роллапы | 8083 |
| `clickhouse-loader` | Загрузка raw и агрегатов из Kafka в ClickHouse | 8085 |
| `audit-api` | Read-only API и BI | 8084 |

## Быстрый старт

Требования: JDK 21 и Docker Compose.

```bash
# 1. Локальная инфраструктура: Kafka, PostgreSQL, ClickHouse, Kafka UI
docker compose up -d

# 2. Сборка и тесты
./gradlew build

# 3. Запуск сервисов (каждый в своём терминале)
./gradlew :station-publisher:bootRun
./gradlew :ingress-service:bootRun
./gradlew :streams-aggregator:bootRun
./gradlew :clickhouse-loader:bootRun
./gradlew :audit-api:bootRun
```

Проверка: `http://localhost:8081/actuator/health` и остальные порты из таблицы.

### Локальные адреса

| Компонент | Адрес |
|---|---|
| Kafka (с хоста) | `localhost:9092` |
| Kafka UI | http://localhost:8090 |
| PostgreSQL | `localhost:5432`, БД `charging`, пользователь `charging` |
| ClickHouse HTTP | http://localhost:8123, `default` / `charging` |
| ClickHouse native | `localhost:9000` |
| Grafana | http://localhost:3000, `admin` / `admin` |

Пароли и переменные для запуска сервисов вне Compose — в [.env.example](.env.example).
Docker Compose читает `.env` автоматически, а Spring Boot — нет. Для `bootRun`
из терминала экспортируйте переменные заранее:

```bash
# bash
set -a; . ./.env; set +a
```

```powershell
# PowerShell
Get-Content .env | ForEach-Object {
    if ($_ -match '^([^#=]+)=(.*)$') {
        [Environment]::SetEnvironmentVariable($matches[1].Trim(), $matches[2].Trim(), 'Process')
    }
}
```

## Контракт события

Модель: `contracts/src/main/kotlin/com/charging/telemetry/contracts/model/TelemetryEvent.kt`.

Схема: `contracts/src/main/resources/schemas/telemetry-event.schema.json` (JSON Schema draft 2020-12).

Пример: [docs/examples/telemetry-event.json](docs/examples/telemetry-event.json).

Обязательные поля: `event_id`, `station_id`, `connector_id`, `event_ts`, `schema_version`.
Остальные метрики опциональны; расширения — в объекте `extra`.

## Сервис подстанций

`station-publisher` — эмулятор парка станций. По умолчанию: **1500 станций × 1 коннектор**,
одно событие в секунду на станцию, итого **1500 rps**. Отправляет `POST /v1/telemetry`
с заголовком `X-API-Key`.

| Параметр | По умолчанию | Назначение |
|---|---|---|
| `publisher.target-rate` | `1500` | Целевой поток событий в секунду |
| `publisher.station-count` | `1500` | Число моделируемых станций |
| `publisher.connectors-per-station` | `1` | Коннекторов на станцию |
| `publisher.profile` | `constant` | `constant` или `day` (суточный профиль) |
| `publisher.buffer-capacity` | `200000` | Предел in-memory буфера |
| `publisher.sender-threads` | `200` | Виртуальные потоки отправки; с запасом под Kafka-ack latency |
| `publisher.api-key` | `dev-station-key` | API-ключ для заголовка `X-API-Key` |
| `publisher.dlq-path` | `data/publisher-dlq.jsonl` | Файл для постоянных ошибок |
| `publisher.dlq-max-bytes` | `268435456` | Предохранитель от DLQ-шторма; после лимита новые записи не пишутся |
| `publisher.retry.*` | `200ms…30s`, jitter `0.2` | Exponential backoff |

Поведение:

- при недоступности ingress события накапливаются в **in-memory** буфере и досылаются
  после восстановления; backpressure замедляет генератор, а не теряет события;
- `429`, `503`, `5xx`, таймауты и сетевые ошибки повторяются с backoff; `Retry-After`
  учитывается;
- `400`, `401/403`, `413`, `415` и другие постоянные `4xx` пишутся в DLQ-файл и не повторяются;
- `409` считается успехом (событие уже принято);
- при перезапуске publisher'а in-memory буфер очищается — это осознанное решение
  (см. [ADR-0011](docs/adr/0011-publisher-outbox-retries.md)).

Метрики: `publisher.events.generated`, `publisher.events.sent`, `publisher.events.retried`,
`publisher.events.dlq`, `publisher.buffer.pending`, `publisher.send.duration`.

Нагрузочная проверка против встроенного mock-ingress:

```bash
PUBLISHER_LOAD_TEST=true ./gradlew :station-publisher:test --tests "*PublisherLoadTest*"
```

В обычном CI нагрузочный тест пропускается.

## Ingress API

`ingress-service` принимает телеметрию и пишет её в Kafka.

```http
POST /v1/telemetry
Content-Type: application/json
X-API-Key: dev-station-key
```

| Код | Когда |
|---|---|
| `202` | Событие записано в `telemetry.raw` с `acks=all` |
| `400` | Невалидный JSON или JSON Schema |
| `401` | Ключ отсутствует или невалиден |
| `403` | Станция/коннектор не принадлежат ключу, отключены или не найдены |
| `413` | Тело больше `ingress.max-body-bytes` |
| `415` | `Content-Type` не `application/json` |
| `429` | Превышен лимит станции; есть `Retry-After` |
| `503` | Kafka недоступна; есть `Retry-After` |

Ingress добавляет `ingested_at` и `payload_hash` (SHA-256 исходного тела) и публикует
событие с ключом `station_id`. Невалидные аутентифицированные события уходят в
`telemetry.dlq`.

```bash
curl -i -X POST http://localhost:8082/v1/telemetry \
  -H "Content-Type: application/json" \
  -H "X-API-Key: dev-station-key" \
  --data-binary @docs/examples/telemetry-event.json
```

Реестр создаётся Flyway при старте: 1500 станций `ST-000001…ST-001500`,
по одному коннектору `CCS-01`, оператор `demo` и ключ `dev-station-key`.
Для production задайте `DEMO_SEED_KEY=false` — миграция V3 удалит демо-ключ.
Кэш реестра — Caffeine, TTL 60 секунд; PostgreSQL не участвует в горячем пути события.
Rate limit — 10 rps на станцию (настраивается).

## Kafka

Kafka — durable inbox между ingress и агрегацией.

| Топик | Партиции | RF (prod) | min ISR | Retention |
|---|---|---|---|---|
| `telemetry.raw` | 12 | 3 | 2 | 7 дней |
| `telemetry.dlq` | 3 | 3 | 2 | 14 дней |
| `telemetry.agg.hourly` | 12 | 3 | 2 | 14 дней |
| `telemetry.agg.daily` | 12 | 3 | 2 | 30 дней |

Локальный single-broker стенд использует RF=1/min ISR=1. Топики создаются
идемпотентным скриптом `deploy/helm/charging-stations/files/kafka/create-topics.sh` через сервис `kafka-init`.

Для проверки RF=3 и under-replicated partitions есть отдельный 3-брокерный стенд:

```bash
docker compose down
docker compose up -d postgres
docker compose -f docker-compose.kafka-ha.yml up -d
```

Ingress против HA:

```bash
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 \
INGRESS_TOPIC_REPLICATION_FACTOR=3 \
INGRESS_MIN_INSYNC_REPLICAS=2 \
./gradlew :ingress-service:bootRun
```

Метрики:

```bash
curl.exe http://localhost:8082/actuator/prometheus | Select-String "kafka_"
```

- `kafka.topic.partitions`
- `kafka.topic.replication_factor`
- `kafka.topic.under_replicated_partitions`
- `kafka.topic.offline_partitions`
- `kafka.topic.log_end_offset`
- `kafka.consumer.lag`

Подробно: [docs/operations/kafka.md](docs/operations/kafka.md).

## Kafka Streams

`streams-aggregator` читает `telemetry.raw`, дедуплицирует события по `event_id`
и считает часовые и суточные агрегаты.

```text
telemetry.raw → dedupe(event_id, 24h) → keyBy(station_id, connector_id)
  → tumbling 1h (grace 1h) → telemetry.agg.hourly
  → tumbling 24h (grace 2h) → telemetry.agg.daily
```

- Event time — `event_ts` станции, а не время записи в Kafka.
- Дубликаты отбрасываются до окон; состояние дедупликации — 24 часа.
- Поздние события в пределах grace учитываются, после закрытия окна — отбрасываются.
- `suppress(untilWindowCloses)` отдаёт одно финальное значение на окно.
- Уникальные сессии хранятся множеством и объединяются при роллапе, поэтому
  суточный `session_count` точен.
- Суточный агрегат появляется около 04:00 UTC следующих суток: daily получает
  вход только после закрытия часовых окон и требует трафика после полуночи.
- Недельные и месячные агрегаты считаются в ClickHouse из суточных (задача #6).
- Состояние восстанавливается из changelog-топиков после рестарта.

Метрики: `streams.dedupe.accepted`, `streams.dedupe.duplicates`,
`streams.raw.parse_errors`.

| Параметр | По умолчанию | Назначение |
|---|---|---|
| `spring.kafka.streams.application-id` | `streams-aggregator` | Consumer group |
| `STREAMS_THREADS` | `4` | Потоков Streams; не больше числа партиций (12) и ядер |
| `STREAMS_COMMIT_INTERVAL_MS` | `5000` | Интервал коммита offset'ов |
| `streams.max-future-skew` | `5m` | Максимальное опережение `event_ts`; защита от скачка stream time |
| `streams.dedupe-retention` | `24h` | Горизонт дедупликации |
| `streams.window-size` | `1h` | Часовое окно |
| `streams.grace` | `1h` | Grace часового окна |
| `streams.daily-grace` | `2h` | Grace суточного окна |
| `streams.suppress-max-records` | `1000000` | Верхняя граница suppress-буфера |
| `streams.aggregate-partitions` | `12` | Партиции agg-топиков |
| `streams.state-dir` | `data/streams-state` | Локальное состояние RocksDB |

Число потоков ограничено числом партиций repartition/agg-топиков (12) и ядрами
машины. На локальном 4-ядерном стенде 4 потока догоняют накопленный лаг примерно
в 10 раз быстрее одного; `commit.interval.ms=5000` снижает накладные расходы на
коммиты, а более длинный интервал компенсируется дедупликацией по `event_id`.

Запуск и тесты:

```bash
./gradlew :streams-aggregator:bootRun
./gradlew :streams-aggregator:test
```

Тесты: `TopologyTestDriver` для дубликатов, поздних событий и роллапов;
Testcontainers — для восстановления состояния из changelog после рестарта.

## ClickHouse

`clickhouse-loader` читает `telemetry.raw`, `telemetry.agg.hourly` и `telemetry.agg.daily`,
буферизует записи и вставляет их в ClickHouse батчами через HTTP (`JSONEachRow`).
Offset подтверждается только после успешной вставки.

| Таблица | Содержимое | TTL | Ключ дедупликации |
|---|---|---|---|
| `raw_events` | сырые события | 7 дней | `station_id, event_ts, event_id` |
| `agg_hourly` | часовые агрегаты | 3 года | `station_id, connector_id, window_start` |
| `agg_daily` | суточные агрегаты | 3 года | то же |
| `agg_weekly` | ISO-недели | 3 года | `station_id, connector_id, period_start` |
| `agg_monthly` | календарные месяцы | 3 года | то же |
| `ingest_audit` | журнал батчей загрузчика | 90 дней | append-only |

Все таблицы данных — `ReplacingMergeTree(version)`: повторная вставка и replay
схлопываются по ключу, а `FINAL` в запросах отдаёт актуальную версию.
Схема применяется загрузчиком при старте из
`clickhouse-loader/src/main/resources/schema/clickhouse.sql`.

Недельные и месячные роллапы пересчитываются из `agg_daily` полным снимком периода
(по умолчанию раз в 5 минут). Это идемпотентно: повторный расчёт заменяет строку,
а не прибавляет к ней.

Проверка:

```bash
curl.exe -u default:charging "http://localhost:8123/?query=SELECT%20count()%20FROM%20telemetry.raw_events%20FINAL"
./gradlew :clickhouse-loader:test
```

Подробно: [docs/operations/clickhouse.md](docs/operations/clickhouse.md).

## Grafana

Дашборды аудита и оперативный обзор поверх ClickHouse. Grafana поднимается вместе
с остальным стендом и читает ClickHouse под пользователем `audit`
с единственным правом `GRANT SELECT`.

```bash
docker compose up -d grafana
# http://localhost:3000, admin / admin
```

Дашборды провижинятся как код из `deploy/helm/charging-stations/files/grafana/dashboards`:

| Дашборд | Содержимое |
|---|---|
| `audit-overview` | события, энергия, сессии и топ станций за период (агрегаты `agg_daily`, `FINAL`) |
| `audit-station` | детализация по станции и коннекторам (агрегаты `agg_daily`, `FINAL`) |
| `audit-live` | оперативный обзор `raw_events`: скорость событий/с, события по минутам, мощность, температура, состояния, последние события |

`audit-live` обновляется каждые 30 секунд и читает `raw_events` **без** `FINAL`
ради скорости — это оперативный обзор, возможны редкие дубликаты доставки.
Аудиторские цифры — только в `audit-overview`/`audit-station` и Audit API.

Источник данных и дашборды описаны в `deploy/helm/charging-stations/files/grafana/provisioning`. Плагин
`grafana-clickhouse-datasource` устанавливается при первом старте контейнера,
поэтому нужен доступ в интернет.

Аутентификация Grafana локальная (`admin` / `admin`); для production нужны
свой пароль, TLS и отключение анонимного доступа.

Подробно: [docs/operations/grafana.md](docs/operations/grafana.md).

## Audit API

Read-only сервис на порту 8084.

| Endpoint | Назначение |
|---|---|
| `GET /v1/aggregates` | Агрегаты с фильтрами по гранулярности, станции и периоду |
| `GET /v1/aggregates/export.csv` | CSV-выгрузка с теми же фильтрами |
| `GET /v1/stations` | Станции и коннекторы из PostgreSQL-реестра |
| `GET /swagger-ui.html` | Swagger UI, спецификация — `/v3/api-docs` |

```bash
curl "http://localhost:8084/v1/aggregates?granularity=day&station_id=ST-000001&from=2026-12-01&to=2026-12-08"
curl -o aggregates.csv "http://localhost:8084/v1/aggregates/export.csv?granularity=month&from=2026-01-01&to=2027-01-01"
```

Ограничения: `size` до 1000, диапазон `hour` — 31 день, `day` — 366 дней,
`week`/`month` — 3 года, экспорт — до 1 млн строк, таймаут запроса — 30 секунд.
Запись невозможна: у пользователя ClickHouse `audit` только `GRANT SELECT`,
write-endpoint'ов нет. Каждый запрос к `/v1/*` пишется в лог доступа.

Аутентификация включается опционально: если задан `AUDIT_API_KEY`, все запросы
к `/v1` требуют заголовок `X-API-Key` с этим значением. Rate limit по умолчанию
выключен; `AUDIT_RATE_LIMIT_RPS` и `AUDIT_RATE_LIMIT_BURST` включают per-client
token bucket (ответ `429` с `Retry-After: 1`). Объём ответа ClickHouse ограничен
`AUDIT_CLICKHOUSE_MAX_RESULT_BYTES` и `AUDIT_CLICKHOUSE_MAX_MEMORY_USAGE`.

Подробно: [docs/operations/audit-api.md](docs/operations/audit-api.md).

## Логи потока

Раз в 5 секунд publisher и ingress пишут фактический throughput в лог:

```text
publisher: generated=1500.0/s sent=1500.0/s retried=0.0/s dlq=0.0/s buffer.pending=0
ingress: accepted=1500.0/s (total=45000) rejected=0.0/s rate_limited=0.0/s kafka_failed=0.0/s dlq=0.0/s
```

Это дешевле построчного логирования: при 1500 rps один запрос — одна строка
превратилась бы в шум и замедлила сервис. Если `buffer.pending` растёт,
publisher отправляет быстрее, чем ingress успевает подтверждать.

## План реализации

Семь задач по порядку схемы взаимодействия:

| № | Задача |
|---|---|
| 1 | [#23 — Инициализация модулей, контрактов и локального стенда](https://github.com/maksimzhalezniakovich/ChargingStationVehicles/issues/23) |
| 2 | [#24 — Сервис подстанций: поток 1500 rps и надёжная отправка](https://github.com/maksimzhalezniakovich/ChargingStationVehicles/issues/24) |
| 3 | [#25 — Сервис приёма и реестр PostgreSQL](https://github.com/maksimzhalezniakovich/ChargingStationVehicles/issues/25) |
| 4 | [#26 — Kafka: durable inbox, топики и retention](https://github.com/maksimzhalezniakovich/ChargingStationVehicles/issues/26) |
| 5 | [#27 — Kafka Streams: дедупликация, окна и роллапы](https://github.com/maksimzhalezniakovich/ChargingStationVehicles/issues/27) |
| 6 | [#28 — ClickHouse: raw и агрегаты](https://github.com/maksimzhalezniakovich/ChargingStationVehicles/issues/28) |
| 7 | [#29 — Audit API: read-only endpoint и BI](https://github.com/maksimzhalezniakovich/ChargingStationVehicles/issues/29) |

Деплой и Kubernetes отложены: задача #30 закрыта как `deferred`.
Дашборды Grafana ведутся отдельной задачей
[#43](https://github.com/maksimzhalezniakovich/ChargingStationVehicles/issues/43),
оперативный Live-дашборд — задачей
[#45](https://github.com/maksimzhalezniakovich/ChargingStationVehicles/issues/45).

## Локальный Kubernetes

Стенд целиком разворачивается в kind: Terraform создаёт кластер, Helm ставит
Kafka, ClickHouse, PostgreSQL, Grafana и пять сервисов, GitHub Actions собирает
образы в GHCR и деплоит их через self-hosted runner.

```bash
terraform -chdir=deploy/terraform apply -auto-approve
helm upgrade --install charging deploy/helm/charging-stations \
  --namespace charging --create-namespace --wait --timeout 10m
```

Подробно: [docs/operations/local-kubernetes.md](docs/operations/local-kubernetes.md).

## Разработка

Основная ветка разработки — `develop`. Каждая задача ведётся в отдельной ветке
`task/<номер>-<слаг>` от `develop`; после ревью и зелёного CI она сливается в `develop`
только merge commit. Заголовок PR задачи начинается с номера из плана: `[3] feat(...)`.
`main` — ветка релизов, обновляется из `develop` отдельным PR.
После merge ветки задач сохраняются. Прямые коммиты в `develop` и `main` запрещены.
Подробно: [docs/development/git-workflow.md](docs/development/git-workflow.md).

## Документация

- [Git workflow](docs/development/git-workflow.md)
- [Локальный Kubernetes](docs/operations/local-kubernetes.md) — kind, Helm, GHCR и self-hosted runner
- [ADR — архитектурные решения](docs/adr/README.md)
- [Архитектурный отчёт](docs/architecture/report.html) — v3.0; упоминает Flink, актуальное решение — Kafka Streams (ADR-0004)
- [Пример события](docs/examples/telemetry-event.json)
