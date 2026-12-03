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
- Docker Compose для локального стенда; Kubernetes для production.

## План реализации

Восемь общих задач по элементам схемы:

| # | Задача |
|---|---|
| [#23](https://github.com/maksimzhalezniakovich/ChargingStationVehicles/issues/23) | Инициализация модулей, контрактов и локального стенда |
| [#24](https://github.com/maksimzhalezniakovich/ChargingStationVehicles/issues/24) | Сервис подстанций: поток 1500 rps и надёжная отправка |
| [#25](https://github.com/maksimzhalezniakovich/ChargingStationVehicles/issues/25) | Сервис приёма и реестр PostgreSQL |
| [#26](https://github.com/maksimzhalezniakovich/ChargingStationVehicles/issues/26) | Kafka: durable inbox, топики, retention |
| [#27](https://github.com/maksimzhalezniakovich/ChargingStationVehicles/issues/27) | Kafka Streams: дедупликация, окна, роллапы |
| [#28](https://github.com/maksimzhalezniakovich/ChargingStationVehicles/issues/28) | ClickHouse: raw и агрегаты |
| [#29](https://github.com/maksimzhalezniakovich/ChargingStationVehicles/issues/29) | Audit API: read-only endpoint и BI |
| [#30](https://github.com/maksimzhalezniakovich/ChargingStationVehicles/issues/30) | Наблюдаемость, сверка и деплой |

Старые детализированные задачи (#1–#22) закрыты как `superseded` и оставлены для истории.

## С чего начать

1. #23 — каркас модулей, контракты и Docker Compose.
2. #24 — publisher для нагрузки.
3. #25 — ingestion и реестр.
4. #26–#28 — Kafka, Kafka Streams, ClickHouse.
