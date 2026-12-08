# Architecture Decision Records

ADR фиксируют архитектурные решения проекта ChargingStationVehicles: контекст, само решение, рассмотренные альтернативы и последствия. Это основной источник истины для разработки; отчёт `docs/architecture/report.html` объясняет решения для защиты перед заказчиком.

| ADR | Решение | Статус |
|---|---|---|
| [0001](0001-event-driven-cqrs.md) | Событийная архитектура и CQRS | Accepted |
| [0002](0002-http-rest-ingestion.md) | HTTP/REST для приёма телеметрии | Accepted |
| [0003](0003-kafka-durable-inbox.md) | Kafka как durable inbox | Accepted |
| [0004](0004-kafka-streams-vs-flink.md) | Kafka Streams вместо Flink | Accepted |
| [0005](0005-clickhouse-analytics.md) | ClickHouse для сырых данных и агрегатов | Accepted |
| [0006](0006-postgresql-registry.md) | PostgreSQL для реестра станций | Accepted |
| [0007](0007-at-least-once-idempotency.md) | At-least-once и идемпотентность по `event_id` | Accepted |
| [0008](0008-audit-api-and-bi.md) | Read-only Audit API и BI | Accepted |
| [0009](0009-kubernetes-ingress.md) | Kubernetes и NGINX Ingress как целевая платформа | Accepted, внедрение отложено |
| [0010](0010-monorepo-modules.md) | Монорепозиторий и модульная структура Gradle | Accepted |
| [0011](0011-publisher-outbox-retries.md) | Publisher: in-memory outbox, retries и DLQ | Accepted |
| [0012](0012-ingress-keys-kafka-ack.md) | Ingress: API-ключ, синхронный Kafka ack и DLQ | Accepted |
| [0013](0013-streams-dedupe-windows-rollups.md) | Kafka Streams: дедупликация, окна и роллапы | Accepted |
| [0014](0014-clickhouse-loader-and-rollups.md) | ClickHouse: загрузчик и роллапы из daily | Accepted |
| [0015](0015-audit-api-read-only.md) | Read-only Audit API поверх ClickHouse | Accepted |
| [0016](0016-grafana-dashboards.md) | Grafana как BI-слой поверх ClickHouse | Accepted |

## Статусы

- **Accepted** — решение принято и действует.
- **Accepted, внедрение отложено** — решение действует архитектурно, реализация перенесена.
- **Superseded** — заменено более новым ADR.

## Правила

1. Одно решение — один ADR.
2. Изменение принятого решения оформляется новым ADR со статусом `Superseded` у старого.
3. ADR не переписывает историю: старые решения остаются в репозитории.
