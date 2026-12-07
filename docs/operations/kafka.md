# Kafka: durable inbox

Kafka хранит сырые события между ingress и Kafka Streams. Это durable inbox:
подтверждённые события можно перечитать после сбоя или ошибки агрегации.

## Топики

| Топик | Партиции | RF (prod) | min.insync.replicas | Retention | Сжатие | Ключ |
|---|---|---|---|---|---|---|
| `telemetry.raw` | 12 | 3 | 2 | 7 дней | zstd | `station_id` |
| `telemetry.dlq` | 3 | 3 | 2 | 14 дней | zstd | `station_id` или `unknown` |

Локальный single-broker стенд использует RF=1 и `min.insync.replicas=1`, потому что
второй и третий брокеры отсутствуют. Production-конфигурация — RF=3, min ISR=2.

`cleanup.policy=delete` для обоих топиков.

## Создание топиков

Скрипт: `docker/kafka/create-topics.sh`. Он идемпотентен:

- создаёт топик, если его нет;
- приводит `retention.ms`, `min.insync.replicas`, `compression.type` и
  `cleanup.policy` к целевым значениям через `kafka-configs.sh`;
- печатает `--describe` для проверки.

Параметры:

| Переменная | По умолчанию | Назначение |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:29092` | Адрес брокеров |
| `KAFKA_REPLICATION_FACTOR` | `1` | RF; для HA — `3` |
| `KAFKA_MIN_INSYNC_REPLICAS` | `1` при RF=1, `2` при RF≥3 | min ISR |
| `KAFKA_RAW_PARTITIONS` | `12` | Партиции raw |
| `KAFKA_DLQ_PARTITIONS` | `3` | Партиции DLQ |
| `KAFKA_RAW_RETENTION_MS` | `604800000` | 7 дней |
| `KAFKA_DLQ_RETENTION_MS` | `1209600000` | 14 дней |
| `KAFKA_COMPRESSION_TYPE` | `zstd` | Сжатие |

Локально скрипт запускается сервисом `kafka-init` в `docker-compose.yml`.

## HA-стенд на 3 брокера

Для реальной проверки RF=3, min ISR=2 и under-replicated partitions есть отдельный
compose-файл:

```bash
docker compose down
docker compose up -d postgres
docker compose -f docker-compose.kafka-ha.yml up -d
```

Кластер: `kafka-1` (localhost:9092), `kafka-2` (localhost:9094), `kafka-3` (localhost:9096).
Kafka UI — http://localhost:8090.

Ingress запускать с:

```bash
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 \
INGRESS_TOPIC_REPLICATION_FACTOR=3 \
INGRESS_MIN_INSYNC_REPLICAS=2 \
./gradlew :ingress-service:bootRun
```

Проверить топики:

```bash
docker compose -f docker-compose.kafka-ha.yml exec -T kafka-1 \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 \
  --describe --topic telemetry.raw
```

Ожидаемо: `ReplicationFactor: 3`, `Isr: 1,2,3`, `min.insync.replicas=2`.

Проверить URP:

1. Открыть метрику ingress:

   ```bash
   curl.exe "http://localhost:8082/actuator/metrics/kafka.topic.under_replicated_partitions?tag=topic:telemetry.raw"
   ```

2. Остановить брокер:

   ```bash
   docker compose -f docker-compose.kafka-ha.yml stop kafka-3
   ```

3. Через 10–30 секунд метрика должна стать больше нуля.

4. Вернуть брокер:

   ```bash
   docker compose -f docker-compose.kafka-ha.yml start kafka-3
   ```

5. URP должен вернуться к нулю.

После проверки вернуть основной стенд:

```bash
docker compose -f docker-compose.kafka-ha.yml down
docker compose up -d
```

## Producer в ingress

Ingress пишет в `telemetry.raw`:

- `acks=all`;
- `enable.idempotence=true`;
- `compression.type=zstd`;
- `linger.ms=20`, `batch.size=65536`;
- `max.in.flight.requests.per.connection=5`;
- `max.block.ms=2000`;
- `202` возвращается только после ack;
- при ошибке Kafka — `503` + `Retry-After`.

## Мониторинг

`KafkaTopicMonitor` в ingress раз в 30 секунд (настраивается) описывает топики
через AdminClient и публикует метрики:

| Метрика | Что показывает |
|---|---|
| `kafka.topic.partitions{topic}` | Число партиций |
| `kafka.topic.replication_factor{topic}` | Replication factor |
| `kafka.topic.under_replicated_partitions{topic}` | Партиции, где ISR меньше числа реплик |
| `kafka.topic.offline_partitions{topic}` | Партиции без живого лидера/ISR |
| `kafka.topic.log_end_offset{topic}` | Суммарный log-end offset |
| `kafka.consumer.lag{group,topic}` | Лаг consumer group Streams; `0`, пока группы нет |

Метрики доступны:

```bash
curl.exe http://localhost:8082/actuator/prometheus | Select-String "kafka_"
```

Для конкретного топика Actuator требует tag:

```bash
curl.exe "http://localhost:8082/actuator/metrics/kafka.topic.replication_factor?tag=topic:telemetry.raw"
```

## Consumer lag и Streams

`streams-aggregator` появится в задаче #5. До этого `kafka.consumer.lag` равен нулю,
потому что consumer group ещё не существует. Когда Streams запустится, монитор
начнёт считать лаг по группе `streams-aggregator` (имя настраивается через
`ingress.monitoring.consumer-group`).

Internal topics Kafka Streams (`*-changelog`, `*-repartition`) создаются самим
Streams. Их replication factor и min ISR настраиваются в задаче #5.
