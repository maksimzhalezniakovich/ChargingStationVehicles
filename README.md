# ChargingStationVehicles

Платформа приёма, хранения и агрегации телеметрии зарядных станций.

## Архитектура

```text
Станции → HTTP/REST → Ingress + Ingestion → Kafka (durable inbox) → Kafka Streams → ClickHouse → Audit API / BI
```

- Средний поток: **1 500 rps**, около **129,6 млн событий в сутки**.
- Гарантия: at-least-once + идемпотентность по `event_id`; `202` только после `acks=all`.
- Kafka: RF=3, `min.insync=2`, 7 дней хранения сырых событий.
- ClickHouse: сырые события 7 дней, агрегаты 3 года (допущение).
- PostgreSQL: реестр станций, коннекторов, операторов и API-ключей.
- CQRS: путь записи отделён от read-only Audit API и BI.
- Агрегация: **Kafka Streams** (Flink не используется).

## Стек

- Kotlin 2.x, JVM 21, Spring Boot.
- Apache Kafka и Kafka Streams.
- ClickHouse.
- PostgreSQL.
- Docker Compose для локального стенда.

## План реализации

Семь общих задач по порядку схемы взаимодействия:

| № | Задача |
|---|---|
| 1 | [#23 — Инициализация модулей, контрактов и локального стенда](https://github.com/maksimzhalezniakovich/ChargingStationVehicles/issues/23) |
| 2 | [#24 — Сервис подстанций: поток 1500 rps и надёжная отправка](https://github.com/maksimzhalezniakovich/ChargingStationVehicles/issues/24) |
| 3 | [#25 — Сервис приёма и реестр PostgreSQL](https://github.com/maksimzhalezniakovich/ChargingStationVehicles/issues/25) |
| 4 | [#26 — Kafka: durable inbox, топики и retention](https://github.com/maksimzhalezniakovich/ChargingStationVehicles/issues/26) |
| 5 | [#27 — Kafka Streams: дедупликация, окна и роллапы](https://github.com/maksimzhalezniakovich/ChargingStationVehicles/issues/27) |
| 6 | [#28 — ClickHouse: raw и агрегаты](https://github.com/maksimzhalezniakovich/ChargingStationVehicles/issues/28) |
| 7 | [#29 — Audit API: read-only endpoint и BI](https://github.com/maksimzhalezniakovich/ChargingStationVehicles/issues/29) |

Деплой и Kubernetes пока отложены: задача #30 закрыта как `deferred`. Старые детализированные задачи #1–#22 закрыты как `superseded`.

## С чего начать

1. #23 — каркас модулей, контракты и Docker Compose.
2. #24 — publisher для нагрузки.
3. #25 — ingestion и реестр.
4. #26–#28 — Kafka, Kafka Streams, ClickHouse.
