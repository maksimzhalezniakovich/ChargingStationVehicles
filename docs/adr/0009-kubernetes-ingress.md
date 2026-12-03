# ADR-0009. Kubernetes и NGINX Ingress как целевая платформа

- **Статус:** Accepted, внедрение отложено
- **Дата:** 2026-12-03
- **Связанные задачи:** #23, #30 (deferred)

## Контекст

Сервисы должны быть отказоустойчивыми, масштабируемыми и доступными по TLS.
Заказчик выбрал Kubernetes. На текущем этапе реализуется только локальный стенд
на Docker Compose; деплой отложен до отдельной задачи.

## Решение

Целевая платформа — Kubernetes:

- NGINX Ingress: TLS-терминация, маршрутизация, rate limit, health checks;
- отдельные Deployment для ingress, streams-aggregator и audit-api;
- Kafka — Strimzi или managed-кластер; ClickHouse — Altinity Operator или managed;
- multi-AZ, PodDisruptionBudget, HPA для ingress и audit-api;
- секреты — Kubernetes Secrets или внешний менеджер секретов.

Локальная разработка — Docker Compose, без Kubernetes.

## Альтернативы

| Вариант | Почему не выбран |
|---|---|
| Виртуальные машины + systemd | Проще, но ручное масштабирование и меньше автоматизации отказоустойчивости |
| ECS/Fargate | Удобно в AWS, но привязывает к облаку; заказчик выбрал Kubernetes |
| Serverless | Плохо подходит для постоянного потока, state store Kafka Streams и долгоживущих соединений |
| Docker Compose в production | Не даёт отказоустойчивости, rolling update и управления ресурсами |

## Последствия

**Плюсы**

- Горизонтальное масштабирование и самовосстановление.
- Единые механизмы TLS, секретов и наблюдаемости.
- Операторы упрощают эксплуатацию Kafka и ClickHouse.

**Минусы и риски**

- Kubernetes — дополнительная операционная сложность.
- Нужны manifests/Helm и runbooks; до этого production-деплой не считается готовым.
- Kafka Streams требует устойчивого локального диска и корректного graceful shutdown.
