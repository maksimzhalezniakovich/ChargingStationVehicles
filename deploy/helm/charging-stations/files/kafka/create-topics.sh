#!/usr/bin/env bash
set -euo pipefail

BOOTSTRAP_SERVER="${KAFKA_BOOTSTRAP_SERVERS:-kafka:29092}"
KAFKA_TOPICS="/opt/kafka/bin/kafka-topics.sh"

REPLICATION_FACTOR="${KAFKA_REPLICATION_FACTOR:-1}"
RAW_PARTITIONS="${KAFKA_RAW_PARTITIONS:-12}"
DLQ_PARTITIONS="${KAFKA_DLQ_PARTITIONS:-3}"

if [ "${REPLICATION_FACTOR}" -ge 3 ]; then
    DEFAULT_MIN_ISR=2
else
    DEFAULT_MIN_ISR=1
fi
MIN_INSYNC_REPLICAS="${KAFKA_MIN_INSYNC_REPLICAS:-${DEFAULT_MIN_ISR}}"

if [ "${MIN_INSYNC_REPLICAS}" -gt "${REPLICATION_FACTOR}" ]; then
    echo "min.insync.replicas (${MIN_INSYNC_REPLICAS}) не может быть больше replication.factor (${REPLICATION_FACTOR})" >&2
    exit 1
fi

RAW_RETENTION_MS="${KAFKA_RAW_RETENTION_MS:-604800000}"
DLQ_RETENTION_MS="${KAFKA_DLQ_RETENTION_MS:-1209600000}"
AGG_HOURLY_PARTITIONS="${KAFKA_AGG_HOURLY_PARTITIONS:-12}"
AGG_DAILY_PARTITIONS="${KAFKA_AGG_DAILY_PARTITIONS:-12}"
AGG_HOURLY_RETENTION_MS="${KAFKA_AGG_HOURLY_RETENTION_MS:-1209600000}"
AGG_DAILY_RETENTION_MS="${KAFKA_AGG_DAILY_RETENTION_MS:-2592000000}"
COMPRESSION_TYPE="${KAFKA_COMPRESSION_TYPE:-zstd}"

echo "Kafka: ${BOOTSTRAP_SERVER}, RF=${REPLICATION_FACTOR}, min.insync.replicas=${MIN_INSYNC_REPLICAS}"

create_topic() {
    local topic="$1"
    local partitions="$2"
    local retention_ms="$3"
    local config="retention.ms=${retention_ms},min.insync.replicas=${MIN_INSYNC_REPLICAS},compression.type=${COMPRESSION_TYPE},cleanup.policy=delete"

    "${KAFKA_TOPICS}" \
        --bootstrap-server "${BOOTSTRAP_SERVER}" \
        --create \
        --if-not-exists \
        --topic "${topic}" \
        --partitions "${partitions}" \
        --replication-factor "${REPLICATION_FACTOR}" \
        --config "retention.ms=${retention_ms}" \
        --config "min.insync.replicas=${MIN_INSYNC_REPLICAS}" \
        --config "compression.type=${COMPRESSION_TYPE}" \
        --config "cleanup.policy=delete"

    # Идемпотентно приводим конфиги существующего топика к целевым.
    /opt/kafka/bin/kafka-configs.sh \
        --bootstrap-server "${BOOTSTRAP_SERVER}" \
        --alter \
        --entity-type topics \
        --entity-name "${topic}" \
        --add-config "${config}"
}

create_topic "telemetry.raw" "${RAW_PARTITIONS}" "${RAW_RETENTION_MS}"
create_topic "telemetry.dlq" "${DLQ_PARTITIONS}" "${DLQ_RETENTION_MS}"
create_topic "telemetry.agg.hourly" "${AGG_HOURLY_PARTITIONS}" "${AGG_HOURLY_RETENTION_MS}"
create_topic "telemetry.agg.daily" "${AGG_DAILY_PARTITIONS}" "${AGG_DAILY_RETENTION_MS}"

echo "Готово:"
"${KAFKA_TOPICS}" --bootstrap-server "${BOOTSTRAP_SERVER}" --list
"${KAFKA_TOPICS}" --bootstrap-server "${BOOTSTRAP_SERVER}" --describe --topic telemetry.raw
"${KAFKA_TOPICS}" --bootstrap-server "${BOOTSTRAP_SERVER}" --describe --topic telemetry.dlq
"${KAFKA_TOPICS}" --bootstrap-server "${BOOTSTRAP_SERVER}" --describe --topic telemetry.agg.hourly
"${KAFKA_TOPICS}" --bootstrap-server "${BOOTSTRAP_SERVER}" --describe --topic telemetry.agg.daily
