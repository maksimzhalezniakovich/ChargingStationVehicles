# Grafana

Дашборды аудита поверх ClickHouse. Grafana — read-only потребитель: источник данных
подключается под пользователем `audit`, у которого только `GRANT SELECT`.

## Доступ

| Параметр | Значение |
|---|---|
| URL | http://localhost:3000 |
| Пользователь | `admin` |
| Пароль | `admin` (переопределяется `GRAFANA_ADMIN_PASSWORD`) |
| Папка дашбордов | `Charging Station Audit` |

Grafana поднимается вместе со стендом:

```bash
docker compose up -d
docker compose ps grafana
docker compose logs -f grafana
```

При первом старте контейнер скачивает плагин `grafana-clickhouse-datasource`
из каталога Grafana, поэтому нужен доступ в интернет. Версия плагина не
фиксируется и на момент написания — 4.25.0.

## Как устроено

```text
Grafana :3000 → ClickHouse HTTP :8123 (пользователь audit, GRANT SELECT)
```

- Datasource `clickhouse-audit` провижинится из
  `deploy/helm/charging-stations/files/grafana/provisioning/datasources/clickhouse.yaml`.
- Логин и пароль ClickHouse передаются в Grafana через переменные окружения
  `CLICKHOUSE_AUDIT_USER` и `CLICKHOUSE_AUDIT_PASSWORD`.
- Дашборды читаются из `deploy/helm/charging-stations/files/grafana/dashboards` через провайдер
  `deploy/helm/charging-stations/files/grafana/provisioning/dashboards/dashboards.yaml`.
- PostgreSQL в Grafana не подключается: справочник станций доступен через Audit API.

## Дашборды

| UID | Название | Что показывает |
|---|---|---|
| `audit-overview` | Audit overview | события, энергия, станции, уникальные сессии, динамика по дням, топ-15 станций |
| `audit-station` | Audit station detail | детализация выбранной станции: события, энергия, сессии, температура, разрезы по коннекторам |
| `audit-live` | Audit live | оперативный обзор `raw_events`: скорость событий/с, события по минутам, активность станций, мощность, температура, состояния, последние события |

`audit-overview` и `audit-station` читают `telemetry.agg_daily` через `FINAL`.
Диапазон по умолчанию — 30 дней; таблица `agg_daily` хранит данные 3 года, но
дашборд ограничен суточной гранулярностью. Почасовые и недельные/месячные срезы
доступны через Audit API.

Особенности запросов:

- диапазон задаётся макросами плагина `$__timeFilter_ms(...)` — они подставляют
  границы с миллисекундной точностью, совместимой с `DateTime64(3)`;
- в аудиторских дашбордах `FINAL` схлопывает версии `ReplacingMergeTree`
  и отдаёт актуальные строки;
- уникальные сессии считаются как `uniqExact(session)` по `arrayJoin(session_ids)`,
  поэтому не задваиваются между коннекторами и днями;
- в таблице топ-станций есть ссылка на `audit-station` с подстановкой `station_id`.

`audit-live` — оперативный, а не аудиторский дашборд:

- читает `raw_events` за последний час, автообновление каждые 30 секунд;
- время отображается в часовом поясе браузера (`timezone: browser`), поэтому
  подписи минуты совпадают с локальными часами; аудиторские дашборды остаются
  в UTC, потому что суточные окна определены в UTC;
- панель «Скорость, событий/с» считает среднее по последней минуте данных
  (`max(event_ts)`), а не по `now()`, и показывает рядом отставание `event_ts`
  от текущего времени: при заполненном буфере publisher события приходят
  с задержкой. Остальные панели считаются за диапазон дашборда;
- запросы идут **без** `FINAL`: это быстрее, но до фонового merge возможны
  редкие дубликаты повторно доставленных событий;
- агрегаты по минутам, станциям и состояниям считаются на лету, поэтому при
  росте `raw_events` за сутки запросы становятся тяжелее — диапазон стоит
  держать в пределах часа;
- аудиторские цифры берутся из `audit-overview`, `audit-station` или Audit API.

Дашборды можно править в UI (`allowUiUpdates: true`) для экспериментов, но
источник истины — JSON-файлы в репозитории: после перезапуска Grafana
провижининг перезапишет изменения.

## Данные

Панели пустые, пока в `agg_daily` нет строк. Нужен полный путь записи:

```bash
./gradlew :station-publisher:bootRun
./gradlew :ingress-service:bootRun
./gradlew :streams-aggregator:bootRun
./gradlew :clickhouse-loader:bootRun
```

Aggregates появляются после закрытия часового окна и записи в
`telemetry.agg.hourly`/`telemetry.agg.daily` и загрузки в ClickHouse.
`audit-live` начинает показывать данные сразу, как только загрузчик вставит
первые строки в `raw_events`, — ждать закрытия окон не нужно.

Пользователь `audit` создаётся init-скриптом
`docker/clickhouse/init/002-audit-user.sql` только на чистом volume ClickHouse.
Если volume уже существовал, примените скрипт вручную:

```bash
docker compose exec -T clickhouse clickhouse-client \
  --user default --password charging --multiquery \
  < docker/clickhouse/init/002-audit-user.sql
```

## Проверка

```bash
# health Grafana
curl http://localhost:3000/api/health

# datasource и дашборды (логин admin/admin)
curl -u admin:admin http://localhost:3000/api/datasources/uid/clickhouse-audit
curl -u admin:admin http://localhost:3000/api/dashboards/uid/audit-overview
curl -u admin:admin http://localhost:3000/api/dashboards/uid/audit-live

# сам источник данных отвечает под audit
curl -u audit:audit "http://localhost:8123/?database=telemetry&query=SELECT%20count()%20FROM%20agg_daily%20FINAL"
curl -u audit:audit "http://localhost:8123/?database=telemetry&query=SELECT%20count()%20FROM%20raw_events%20WHERE%20event_ts%20%3E%3D%20now()%20-%20INTERVAL%201%20HOUR"
```

## Ограничения и production

- Аутентификация Grafana — локальная, без SSO. Пароль по умолчанию `admin`
  годится только для локального стенда.
- TLS и внешний доступ не настроены; наружу Grafana не выставляется.
- Анонимный доступ отключён; `GF_USERS_ALLOW_SIGN_UP=false`.
- Плагин ставится из интернета при старте. Для закрытого контура нужно
  собрать образ с предустановленным плагином или смонтировать его в
  `/var/lib/grafana/plugins`.
- Версия Grafana зафиксирована в `docker-compose.yml` (`grafana/grafana:13.2.7`),
  версия плагина — нет.
- Дашборды не покрыты автоматическими тестами: проверка ручная, через
  провижининг и запросы к datasource.

## Диагностика

| Симптом | Причина и действие |
|---|---|
| Datasource «connection refused» | ClickHouse не healthy; проверьте `docker compose ps clickhouse` |
| `401` от ClickHouse | пользователь `audit` не создан на существующем volume; примените init-скрипт вручную |
| Панели пустые | `audit-live` — в `raw_events` нет событий; аудиторские дашборды — нет строк в `agg_daily` за период (суточное окно закрывается на следующий день + 2 часа grace) |
| Плагин не установился | нет доступа в интернет; смотрите `docker compose logs grafana` |
| Новый дашборд не появился | файл мог не подхватиться на лету; перезапустите `docker compose restart grafana` |
| Дашбордов нет в UI | проверьте путь `/var/lib/grafana/dashboards` и права на JSON-файлы |
