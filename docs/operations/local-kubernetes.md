# Локальный Kubernetes: Terraform + Helm

Стенд целиком (инфраструктура + пять сервисов) разворачивается в kind-кластер
на рабочей машине. CI/CD — GitHub Actions: образы собираются в облаке и
публикуются в GHCR, деплой выполняет self-hosted runner, потому что кластер
живёт на ноутбуке и из облака недоступен.

```text
GitHub Actions (ubuntu-latest)          self-hosted runner
  docker buildx ×5  ──push──▶ GHCR  ──pull──▶ docker  ──kind load──▶ kind
                                                                      │
                                            helm upgrade ─────────────┘
```

## Состав

| Путь | Назначение |
|---|---|
| `Dockerfile` | Один параметризованный образ для всех сервисов (`MODULE`, `PORT`) |
| `deploy/terraform` | kind-кластер (`tehcyx/kind`); `destroy` удаляет кластер со всем содержимым |
| `deploy/helm/charging-stations` | Чарт: Kafka, ClickHouse, PostgreSQL, Grafana и пять сервисов |
| `deploy/helm/charging-stations/files` | Скрипт создания топиков и provisioning Grafana — общий источник с `docker-compose.yml` |
| `.github/workflows/deploy.yml` | Сборка образов в GHCR и деплой на self-hosted runner |

## Требования

- Docker Desktop (Linux containers) с 4+ CPU и 8+ ГБ памяти.
- `kind`, `kubectl`, `helm` 4.x, `terraform` 1.6+ в `PATH`.
- Свободно ~15 ГБ диска: образы приложений (~3,5 ГБ), образы инфраструктуры,
  PVC (Kafka 5 ГиБ, ClickHouse 5 ГиБ, PostgreSQL 2 ГиБ).

## Ручной запуск

```bash
# 1. Кластер: Terraform создаёт kind и пишет kubeconfig.
terraform -chdir=deploy/terraform init
terraform -chdir=deploy/terraform apply -auto-approve

# 2. Образы приложений: один Dockerfile, по одному вызову на модуль.
for spec in "station-publisher 8081" "ingress-service 8082" \
            "streams-aggregator 8083" "audit-api 8084" "clickhouse-loader 8085"; do
  set -- $spec
  docker build --build-arg MODULE=$1 --build-arg PORT=$2 -t charging/$1:dev .
  kind load docker-image charging/$1:dev --name charging-local
done

# 3. Релиз: инфраструктура и сервисы одним чартом.
helm upgrade --install charging deploy/helm/charging-stations \
  --namespace charging --create-namespace --wait --timeout 10m
```

Первый запуск занимает 5–10 минут: kind скачивает образ узла, Kafka и
ClickHouse инициализируют PVC, ingress применяет миграции Flyway и сеет
1500 станций.

## Доступ

Все сервисы — `ClusterIP`: наружу кластер ничего не публикует. Доступ с
машины — через `kubectl port-forward`, он слушает `127.0.0.1`.

```bash
kubectl -n charging port-forward svc/grafana 3000:3000        # Grafana, admin/admin
kubectl -n charging port-forward svc/audit-api 8084:8084      # Audit API + Swagger UI
kubectl -n charging port-forward svc/ingress-service 8082:8082
kubectl -n charging port-forward svc/kafka 9092:9092          # kafka-topics.sh с хоста
```

Grafana: <http://localhost:3000>, дашборды `audit-overview`, `audit-station`,
`audit-live` в папке «Charging Station Audit». Audit API: `/v1/...`,
Swagger — `/swagger-ui.html`.

## Проверка состояния

```bash
kubectl -n charging get pods
kubectl -n charging get pvc
helm -n charging status charging
kubectl -n charging logs deploy/ingress-service --tail=100
kubectl -n charging get events --sort-by=.lastTimestamp | tail -30
```

Ожидаемое состояние: `kafka-0`, `clickhouse-0`, `postgres-0` в `Running`,
пять Deployment'ов в `Ready`, `kafka-init` завершён (`Completed` до очистки).

Актуатор доступен и внутри кластера:

```bash
kubectl -n charging exec deploy/ingress-service -- \
  curl -fsS localhost:8082/actuator/health
```

Проверка потока данных: `audit-live` в Grafana должен показывать события в
последней минуте (publisher отправляет `PUBLISHER_TARGET_RATE`, по умолчанию
300 rps — четыре CPU физически не тянут 1500 rps вместе с Kafka и ClickHouse).

```bash
kubectl -n charging exec clickhouse-0 -- clickhouse-client \
  --user default --password charging --database telemetry \
  --query "SELECT count() FROM raw_events WHERE event_ts > now() - INTERVAL 5 MINUTE"
```

## Настройка

Значения — в `deploy/helm/charging-stations/values.yaml`. Что чаще меняют:

| Параметр | По умолчанию | Смысл |
|---|---|---|
| `config.publisherTargetRate` | `300` | Целевой поток publisher'а, rps |
| `config.publisherStationCount` | `1500` | Станций в эмуляции |
| `image.registry` / `image.tag` | `charging` / `dev` | Локальные образы; в CI — GHCR и SHA коммита |
| `credentials.*` | пароли стенда | Передаются в Secret; для другого окружения — `--set` |

Пароли по умолчанию рассчитаны только на локальный стенд. Для любого другого
окружения передавайте их через `--set` или отдельный values-файл, который не
коммитится (`.env` и `*.local.yaml` не в репозитории).

## CI/CD

`deploy.yml` запускается вручную (`workflow_dispatch`) или на тег `v*`:

1. `images` — матрица из пяти модулей, `docker buildx` с кэшем GHA, теги
   `ghcr.io/<owner>/charging-stations/<module>:<sha>` и `:latest`.
2. `deploy` — self-hosted runner: проверяет инструменты, при отсутствии
   кластера выполняет `terraform apply`, забирает образы из GHCR через
   `docker pull` и загружает их в kind (`kind load docker-image`), затем
   `helm upgrade --install --wait` и smoke-тест Audit API.

Образы загружаются в kind с хоста, а не через `imagePullSecret`: kubelet
kind-узла не ходит в GHCR, зато видит локальный docker-образ после
`kind load`.

### Настройка self-hosted runner

1. Settings → Actions → Runners → New self-hosted runner → Windows x64.
2. Развернуть архив, выполнить `config.cmd` из каталога runner'а (токен
   одноразовый).
3. Запустить как службу: `./svc.sh install` + `./svc.sh start` (или
   `config.cmd --runasservice`).
4. Убедиться, что служба видит `docker`, `kind`, `kubectl`, `helm` и
   `terraform` в `PATH`. Служба не наследует `PATH` пользовательской сессии:
   если `terraform` установлен в `%LOCALAPPDATA%\Programs\terraform`, добавьте
   каталог в системный `PATH` либо в `.env` службы.

Раннеру доступен локальный docker daemon и каталог кластера kind — это
осознанное решение для локального стенда. Для общего раннера в организации
такой workflow не годится.

## Обновление и удаление

```bash
# Обновление после изменения кода: собрать образ, загрузить, обновить релиз.
docker build --build-arg MODULE=ingress-service --build-arg PORT=8082 -t charging/ingress-service:dev .
kind load docker-image charging/ingress-service:dev --name charging-local
helm upgrade charging deploy/helm/charging-stations -n charging

# Удалить приложения и инфраструктуру, сохранив кластер и PVC.
helm -n charging uninstall charging

# Удалить всё: кластер, PVC и образы узла.
terraform -chdir=deploy/terraform destroy -auto-approve
```

`helm uninstall` не удаляет PVC StatefulSet'ов и `grafana-data`: данные
остаются до `terraform destroy` или `kubectl delete pvc`.

## Отличия от docker-compose

- Kafka слушает `9092` (в compose — внутренний `29092` + внешний `9092`):
  внешний listener не нужен, сервисы внутри кластера видят `kafka:9092`.
- publisher ограничен 300 rps вместо 1500: на ноутбуке все компоненты делят
  четыре CPU.
- Нет Kafka UI: топики смотрят через `kafka-topics.sh` в pod'е `kafka-0`.
- Топики создаёт Job `kafka-init` (Helm hook), а не сервис `kafka-init`
  compose. Job идемпотентен и перезапускается на каждом `upgrade`.

## Диагностика

| Симптом | Что проверить |
|---|---|
| Pod в `Pending` | `kubectl -n charging describe pod ...`: не хватает CPU/памяти или PVC не связался |
| Pod в `CrashLoopBackOff` | `kubectl -n charging logs <pod> --previous`; чаще всего неверный пароль в Secret |
| `kafka-init` падает | `kubectl -n charging logs job/kafka-init`; Job ждёт готовности Kafka, повторных попыток 6 |
| Grafana без данных | datasource `clickhouse-audit` в UI → Save & test; пользователь `audit` должен иметь `GRANT SELECT` |
| `kind` не стартует | Docker Desktop: ≥8 ГБ памяти, WSL2, свободные порты API-сервера |
| Образ не найден в pod'е | образ не загружен: `kind load docker-image charging/<module>:dev --name charging-local` |
