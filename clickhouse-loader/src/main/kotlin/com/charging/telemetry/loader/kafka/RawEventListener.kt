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
 * Дедупликация двойная: в батче — по тому же ключу, что и в ClickHouse
 * `(station_id, event_ts, event_id)`, в самой таблице — `ReplacingMergeTree`.
 * Повтор события с тем же `event_id`, но другим `event_ts` — это отдельная
 * строка и в ClickHouse, поэтому в батче он тоже не схлопывается.
 * Offset подтверждается только после успешной вставки.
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
                    row?.let { PartitionedRow(record.partition(), it) }
                }.distinctBy { Triple(it.row.stationId, it.row.eventTs, it.row.eventId) }

        val insertedByPartition = rows.groupingBy { it.partition }.eachCount().mapValues { it.value.toLong() }

        try {
            if (rows.isNotEmpty()) {
                client.insert(RAW_TABLE, rows.map { TelemetryJson.toJson(it.row) })
                insertedRows.increment(rows.size.toDouble())
            }
        } catch (e: Exception) {
            auditWriter.record(RAW_TABLE, records, emptyMap(), e.message)
            throw e
        }

        auditWriter.record(RAW_TABLE, records, insertedByPartition, null)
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
