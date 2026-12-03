# ChargingStationVehicles

Платформа приёма, хранения и агрегации телеметрии зарядных станций.

## Архитектура

```text
Станции → HTTP/REST → Ingestion → Kafka (durable inbox) → Kafka Streams → ClickHouse → Audit API / BI
```

- Средний поток: **1 500 rps**, около **129,6 млн событий в сутки**.
- Гарантия: at-least-once + идемпотентность по `event_id`; `202` только после `acks=all`.
- Kafka: RF=3, `min.insync=2`, 7 дней хранения сырых событий.
- ClickHouse: сырые события 7 дней, агрегаты 3 года (допущение).
- PostgreSQL: реестр станций, коннекторов, операторов и API-ключей.
- CQRS: путь записи отделён от read-only Audit API и BI.

## Стек

- Kotlin 2.x, JVM 21, Spring Boot.
- Apache Kafka и Kafka Streams.
- ClickHouse.
- PostgreSQL.
- Docker Compose для локального стенда; Kubernetes для production.

## План реализации

Задачи сгруппированы по milestones:

0. Инфраструктура и контракты
1. Station Publisher
2. Ingestion
3. PostgreSQL Registry
4. Kafka
5. Kafka Streams
6. ClickHouse
7. Audit API и BI
8. Observability и надёжность
9. Деплой и документация

- [Issues](https://github.com/maksimzhalezniakovich/ChargingStationVehicles/issues)
- [Milestones](https://github.com/maksimzhalezniakovich/ChargingStationVehicles/milestones)

## С чего начать

1. Issue #1 — каркас проекта, модули и CI.
2. Issue #3 — локальный Docker Compose стенд.
3. Issue #4 — симулятор станций для нагрузки.
