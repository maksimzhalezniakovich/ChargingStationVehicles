package com.charging.telemetry.loader.kafka

import com.charging.telemetry.contracts.TelemetryJson
import com.charging.telemetry.contracts.model.AggregateRecord
import com.charging.telemetry.loader.audit.IngestAuditWriter
import com.charging.telemetry.loader.clickhouse.AggregateRow
import com.charging.telemetry.loader.clickhouse.ClickHouseClient
import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.MeterRegistry
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.slf4j.LoggerFactory
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.kafka.support.Acknowledgment
import org.springframework.stereotype.Component

/**
 * Загружает часовые и суточные агрегаты из топиков Kafka Streams.
 *
 * Агрегаты уже финальные и детерминированные, поэтому повторная вставка
 * безопасна: ключ окна совпадает, `ReplacingMergeTree(version)` оставляет
 * одну строку.
 */
@Component
class AggregateEventListener(
    private val client: ClickHouseClient,
    private val auditWriter: IngestAuditWriter,
    private val dlqPublisher: LoaderDlqPublisher,
    meterRegistry: MeterRegistry,
) {
    private val log = LoggerFactory.getLogger(javaClass)
    private val parseErrors: Counter = meterRegistry.counter("clickhouse.loader.parse_errors", "table", "agg")
    private val hourlyRows: Counter = meterRegistry.counter("clickhouse.loader.rows", "table", HOURLY_TABLE)
    private val dailyRows: Counter = meterRegistry.counter("clickhouse.loader.rows", "table", DAILY_TABLE)

    @KafkaListener(topics = ["\${clickhouse.loader.hourly-topic}"])
    fun onHourly(
        records: List<ConsumerRecord<String, String>>,
        acknowledgment: Acknowledgment,
    ) {
        handle(records, acknowledgment, HOURLY_TABLE, hourlyRows)
    }

    @KafkaListener(topics = ["\${clickhouse.loader.daily-topic}"])
    fun onDaily(
        records: List<ConsumerRecord<String, String>>,
        acknowledgment: Acknowledgment,
    ) {
        handle(records, acknowledgment, DAILY_TABLE, dailyRows)
    }

    private fun handle(
        records: List<ConsumerRecord<String, String>>,
        acknowledgment: Acknowledgment,
        table: String,
        insertedRows: Counter,
    ) {
        val rows =
            records
                .mapNotNull { record ->
                    val row = parse(record.value())
                    if (row == null) {
                        dlqPublisher.publish(table, record, "invalid_aggregate")
                    }
                    row?.let { PartitionedRow(record.partition(), it) }
                }.distinctBy { Triple(it.row.stationId, it.row.connectorId, it.row.windowStart) }

        val insertedByPartition = rows.groupingBy { it.partition }.eachCount().mapValues { it.value.toLong() }

        try {
            if (rows.isNotEmpty()) {
                client.insert(table, rows.map { TelemetryJson.toJson(it.row) })
                insertedRows.increment(rows.size.toDouble())
            }
        } catch (e: Exception) {
            auditWriter.record(table, records, emptyMap(), e.message)
            throw e
        }

        auditWriter.record(table, records, insertedByPartition, null)
        acknowledgment.acknowledge()
    }

    private fun parse(value: String): AggregateRow? =
        runCatching { AggregateRow.from(TelemetryJson.fromJson<AggregateRecord>(value)) }
            .onFailure {
                parseErrors.increment()
                log.warn("Не удалось разобрать агрегат: {}", it.message)
            }.getOrNull()

    private companion object {
        const val HOURLY_TABLE = "agg_hourly"
        const val DAILY_TABLE = "agg_daily"
    }
}
