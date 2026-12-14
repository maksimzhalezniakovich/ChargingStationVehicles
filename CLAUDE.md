# CLAUDE.md

Инструкции для Claude Code при работе с репозиторием ChargingStationVehicles.

## Что это за проект

Платформа телеметрии зарядных станций: приём событий, durable-буфер, потоковая
агрегация и read-only доступ для аудита.

```text
Станции → HTTP/REST → Ingress + Ingestion → Kafka → Kafka Streams → ClickHouse → Audit API / BI
```

Нагрузка: 1500 rps в среднем, ~129,6 млн событий в сутки, сообщение ~500 байт.
Свежесть агрегатов для аудита не критична. Подтверждённые события терять нельзя.

## Стек

- Kotlin 2.4.21, JVM 21, Spring Boot 4.2.0, Gradle 9.8 (wrapper).
- Jackson 3 (`tools.jackson.*`), JSON Schema draft 2020-12 (networknt 3.x).
- Apache Kafka 4.x, Kafka Streams, ClickHouse, PostgreSQL.
- Тесты: JUnit 6, Kotlin Test; для интеграционных — Testcontainers.
- Линт: ktlint через Gradle-плагин.

Версии зависимостей — только в `gradle/libs.versions.toml`. Не хардкодьте версии
в модульных build-файлах без необходимости.

## Структура модулей

| Модуль | Ответственность | Порт |
|---|---|---|
| `contracts` | Модель `TelemetryEvent`, JSON Schema, `TelemetryContract`, `TelemetryJson` | — |
| `station-publisher` | Генерация телеметрии, буфер и retry при отправке | 8081 |
| `ingress-service` | Валидация, API-ключи, реестр, Kafka producer | 8082 |
| `streams-aggregator` | Дедупликация по `event_id`, окна, роллапы | 8083 |
| `clickhouse-loader` | Загрузка raw и агрегатов из Kafka в ClickHouse | 8085 |
| `audit-api` | Read-only REST/CSV поверх ClickHouse | 8084 |

Grafana — инфраструктурный контейнер, не Gradle-модуль: дашборды и datasource
лежат в `deploy/helm/charging-stations/files/grafana`, порт 3000. Grafana читает ClickHouse под `audit`.

Правила зависимостей:

- `contracts` не зависит от сервисов.
- Сервисы не импортируют код друг друга.
- Общие модели и схемы — только в `contracts`.

## Архитектурные инварианты

1. **At-least-once + идемпотентность.** Exactly-once не используется. `event_id`
   генерируется станцией один раз и повторяется при retry.
2. **`202` только после `acks=all`.** Ingress не подтверждает событие, пока Kafka
   не подтвердила запись.
3. **Kafka — durable inbox.** `telemetry.raw`: 12 партиций, ключ `station_id`,
   retention 7 дней, zstd. `telemetry.dlq`: 3 партиции, retention 14 дней.
   Агрегаты: `telemetry.agg.hourly` — 14 дней, `telemetry.agg.daily` — 30 дней.
   Production: RF=3, `min.insync.replicas=2`; локально RF=1/min ISR=1.
   Для проверки RF=3 есть `docker-compose.kafka-ha.yml` (3 брокера).
   Ingress публикует метрики `kafka.topic.*` и `kafka.consumer.lag` через
   `KafkaTopicMonitor` (включая `min.insync.replicas`); internal topics Streams
   создаёт сам. `INGRESS_REQUIRE_HA=true` не даёт стартовать при RF<2.
4. **Агрегация — Kafka Streams, не Flink.** Flink в проекте не используется.
5. **PostgreSQL — control plane.** Реестр станций и ключей не участвует в горячем пути;
   ingress читает его через кэш.
6. **ClickHouse — read side.** `raw_events` — 7 дней, `agg_hourly`/`agg_daily`/
   `agg_weekly`/`agg_monthly` — 3 года, идемпотентная запись через
   `ReplacingMergeTree(version)`. Схема — `clickhouse-loader/src/main/resources/schema/clickhouse.sql`.
7. **CQRS.** Audit API и Grafana только читают. Запись через Audit API невозможна;
   Grafana подключается к ClickHouse под пользователем `audit` с `GRANT SELECT`.
   Дашборды провижинятся как код из `deploy/helm/charging-stations/files/grafana`, образ Grafana — в
   `docker-compose.yml`. Если задан `AUDIT_API_KEY`, запросы к `/v1` требуют
   `X-API-Key`; `AUDIT_RATE_LIMIT_RPS` включает per-client rate limit (по умолчанию
   выключен для локального стенда). Объём ответа ClickHouse ограничен
   `max_result_bytes` и `max_memory_usage`.
8. **NGINX Ingress** завершает TLS. mTLS и клиентские сертификаты не используются.
9. **Publisher — эмулятор, не production-станция.** Парк по умолчанию 1500 × 1,
   целевой поток 1500 rps. Локальный буфер **in-memory**: переживает недоступность
   ingress, но не перезапуск publisher'а. Постоянные `4xx` пишутся в DLQ-файл
   (`data/publisher-dlq.jsonl`) и не повторяются; `409` считается успехом.
   API-ключ передаётся в `X-API-Key` (по умолчанию `dev-station-key`).
   DLQ-файл ограничен `publisher.dlq-max-bytes`; после лимита новые записи не пишутся.
10. **Ingress подтверждает только после Kafka.** `202` возвращается после
    `acks=all`; своего outbox у ingress нет — Kafka durable inbox, publisher
    держит событие до `202`. Реестр в PostgreSQL читается через Caffeine-кэш
    (TTL 60s) с отдельным коротким негативным кэшем (5s), не в горячем пути. Ключ хранится как SHA-256; для демо используется
    один операторский ключ `dev-station-key`. Невалидные аутентифицированные
    события уходят в `telemetry.dlq`; rate limit — 10 rps на станцию.
    Seed: 1500 станций × 1 коннектор через Flyway.
11. **Streams: event time и окна.** `streams-aggregator` читает `telemetry.raw`,
    дедуплицирует по `event_id` в `WindowStore` (retention 24h), считает часовые
    tumbling-окна (grace 1h) и суточные из часовых (grace 2h). `event_ts` старше
    `streams.max-future-skew` (5m) ограничивается, чтобы скачок времени не закрыл
    окна. Результат — `telemetry.agg.hourly` и `telemetry.agg.daily`.
    Недельные и месячные роллапы — в ClickHouse; прямой записи в CH из Streams нет.
    Состояние восстанавливается из changelog-топиков.
12. **ClickHouse-загрузчик.** `clickhouse-loader` читает raw и agg-топики батчами,
    вставляет через HTTP `JSONEachRow` и подтверждает offset только после успешной
    вставки. При ошибке батч повторяется бесконечно, пока ClickHouse не
    восстановится: фиксированное число попыток в batch-listener приводит к потере
    батча. Журнал батчей — `ingest_audit`. Недельные и месячные роллапы
    пересчитываются из `agg_daily FINAL` полным снимком периода, а не MV-инкрементом.

`docs/adr/` — источник истины по решениям. Если решение меняется, добавьте новый ADR,
а старый пометьте как `Superseded`.

Известное расхождение: `docs/architecture/report.html` (v3.0) ещё упоминает Flink.
Актуальное решение — Kafka Streams (ADR-0004). Отчёт обновляется отдельно по запросу.

## Команды

```bash
./gradlew build                 # сборка + тесты + ktlintCheck
./gradlew test                  # только тесты
./gradlew ktlintCheck           # линт
./gradlew ktlintFormat          # автоформат

docker compose up -d            # Kafka, PostgreSQL, ClickHouse, Kafka UI
docker compose down -v          # остановить и удалить данные
docker compose -f docker-compose.kafka-ha.yml up -d  # 3-брокерный Kafka для RF=3

./gradlew :ingress-service:bootRun
./gradlew :ingress-service:test      # Testcontainers: Kafka + PostgreSQL
./gradlew :streams-aggregator:bootRun
./gradlew :streams-aggregator:test   # TopologyTestDriver + Testcontainers (restart)
./gradlew :clickhouse-loader:bootRun
./gradlew :clickhouse-loader:test    # Testcontainers: ClickHouse + Kafka
./gradlew :audit-api:test            # Testcontainers: ClickHouse + PostgreSQL

# Нагрузочная проверка publisher'а против mock-ingress (не входит в обычный CI)
PUBLISHER_LOAD_TEST=true ./gradlew :station-publisher:test --tests "*PublisherLoadTest*"
```

Проверка сервиса: `GET http://localhost:<port>/actuator/health`.

## Git workflow

Полное описание — в `docs/development/git-workflow.md`. Кратко:

1. `develop` — интеграционная ветка и ветка по умолчанию; `main` — только релизы.
2. Одна задача — одна ветка от актуального `develop`:
   `task/<номер-задачи>-<краткий-слаг>`, например `task/3-ingress-registry`.
   Номер — порядковый номер задачи в плане 1–7, не ID GitHub Issue.
3. Все коммиты задачи идут в эту ветку. Прямые коммиты в `develop` и `main` запрещены.
4. Ветка пушится в `origin` по мере работы; WIP-коммиты допустимы.
5. Заголовок PR задачи начинается с номера из плана: `[3] feat(ingress): ...`.
   Для `chore`/`fix` — `[chore]`/`[fix]`.
6. Задача завершена → PR в `develop` → зелёный CI → **ревью и явное одобрение** →
   merge **merge commit**.
7. Без одобрения пользователя PR не мержить. GitHub не даёт владельцу одобрить
   собственный PR, поэтому ревью фиксируется в чате.
8. Squash и rebase при слиянии не использовать: они уничтожают историю коммитов.
9. После merge ветку **не удалять**: она остаётся в `origin` и локально.
   Issue закрыть со ссылкой на PR.
10. Релиз: отдельный PR `develop` → `main` по явной команде.

Для мелких инфраструктурных правок — `chore/<слаг>`, для срочных исправлений — `fix/<слаг>`.

## Соглашения

- Код и идентификаторы — на английском; документация и комментарии — на русском.
- JSON в проводе — `snake_case`; Kotlin-поля — `camelCase`. Преобразование задаёт
  `TelemetryJson.mapper`, не дублируйте его настройки в сервисах.
- Новые поля события: сначала схема и модель в `contracts`, затем потребители.
- Секреты и пароли — только через переменные окружения; `.env` не коммитится.
- Коммиты и push выполняются в ветке текущей задачи, а не в `develop` и не в `main`.

## Тестирование

- Контракт: `contracts/src/test/.../TelemetryContractTest.kt`.
- Kafka Streams: `TopologyTestDriver` для дубликатов, поздних событий и роллапов;
  Testcontainers — для восстановления состояния из changelog после рестарта.
- ClickHouse: Testcontainers — TTL, дедупликация `ReplacingMergeTree`,
  роллапы из daily, загрузка raw и агрегатов из Kafka.
- Audit API: Testcontainers ClickHouse + PostgreSQL — фильтры, пагинация, CSV,
  справочник станций, OpenAPI и невозможность записи под пользователем `audit`.
- Интеграционные тесты с Kafka/PostgreSQL/ClickHouse: Testcontainers.
- Нагрузочные проверки — отдельная отложенная задача.

## Документация

- `docs/operations/kafka.md` — топики, retention, HA-стенд и метрики Kafka.
- `docs/operations/clickhouse.md` — схема, TTL, загрузчик, роллапы и сверка.
- `docs/operations/grafana.md` — дашборды, datasource, read-only доступ и диагностика.
- `docs/operations/local-kubernetes.md` — кластер kind, Helm-чарт, GHCR и self-hosted runner.
- `docs/development/git-workflow.md` — процесс веток, коммитов и merge.
- `docs/adr/README.md` — индекс ADR.
- `docs/architecture/report.html` — отчёт для защиты архитектуры.
- `docs/examples/telemetry-event.json` — эталонное событие.
