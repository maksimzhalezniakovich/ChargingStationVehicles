package com.charging.telemetry.loader.kafka

import com.charging.telemetry.contracts.TelemetryJson
import com.charging.telemetry.contracts.model.TelemetryEvent
import com.charging.telemetry.loader.audit.IngestAuditWriter
import com.charging.telemetry.loader.clickhouse.ClickHouseClient
import com.charging.telemetry.loader.clickhouse.RawEventRow
import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.MeterRegistry
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.slf4j.LoggerFactory
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.kafka.support.Acknowledgment
import org.springframework.stereotype.Component

/**
 * Пишет сырые события в `raw_events`.
 *
 * Дедупликация двойная: `event_id` внутри батча и `ReplacingMergeTree` по ключу
 * `(station_id, event_ts, event_id)` в ClickHouse. Offset подтверждается только
 * после успешной вставки.
 */
@Component
class RawEventListener(
    private val client: ClickHouseClient,
    private val auditWriter: IngestAuditWriter,
    private val dlqPublisher: LoaderDlqPublisher,
    meterRegistry: MeterRegistry,
) {
    private val log = LoggerFactory.getLogger(javaClass)
    private val parseErrors: Counter = meterRegistry.counter("clickhouse.loader.parse_errors", "table", RAW_TABLE)
    private val insertedRows: Counter = meterRegistry.counter("clickhouse.loader.rows", "table", RAW_TABLE)

    @KafkaListener(topics = ["\${clickhouse.loader.raw-topic}"])
    fun onBatch(
        records: List<ConsumerRecord<String, String>>,
        acknowledgment: Acknowledgment,
    ) {
        val rows =
            records
                .mapNotNull { record ->
                    val row = parse(record.value())
                    if (row == null) {
                        dlqPublisher.publish(RAW_TABLE, record, "invalid_event")
                    }
                    row
                }.distinctBy { it.eventId }

        try {
            if (rows.isNotEmpty()) {
                client.insert(RAW_TABLE, rows.map(TelemetryJson::toJson))
                insertedRows.increment(rows.size.toDouble())
            }
        } catch (e: Exception) {
            auditWriter.record(RAW_TABLE, records, 0, e.message)
            throw e
        }

        auditWriter.record(RAW_TABLE, records, rows.size, null)
        acknowledgment.acknowledge()
    }

    private fun parse(value: String): RawEventRow? =
        runCatching { RawEventRow.from(TelemetryJson.fromJson<TelemetryEvent>(value)) }
            .onFailure {
                parseErrors.increment()
                log.warn("Не удалось разобрать событие для raw_events: {}", it.message)
            }.getOrNull()

    private companion object {
        const val RAW_TABLE = "raw_events"
    }
}
