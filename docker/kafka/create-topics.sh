#!/usr/bin/env bash
set -euo pipefail

BOOTSTRAP_SERVER="kafka:29092"
KAFKA_TOPICS="/opt/kafka/bin/kafka-topics.sh"

echo "Создаю топики в ${BOOTSTRAP_SERVER}"

"${KAFKA_TOPICS}" \
    --bootstrap-server "${BOOTSTRAP_SERVER}" \
    --create \
    --if-not-exists \
    --topic telemetry.raw \
    --partitions 12 \
    --replication-factor 1 \
    --config retention.ms=604800000 \
    --config compression.type=zstd

"${KAFKA_TOPICS}" \
    --bootstrap-server "${BOOTSTRAP_SERVER}" \
    --create \
    --if-not-exists \
    --topic telemetry.dlq \
    --partitions 3 \
    --replication-factor 1 \
    --config retention.ms=1209600000

echo "Готово:"
"${KAFKA_TOPICS}" --bootstrap-server "${BOOTSTRAP_SERVER}" --list
