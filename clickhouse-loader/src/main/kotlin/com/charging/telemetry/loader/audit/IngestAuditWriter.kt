package com.charging.telemetry.loader.audit

import com.charging.telemetry.contracts.TelemetryJson
import com.charging.telemetry.loader.clickhouse.ClickHouseClient
import com.charging.telemetry.loader.clickhouse.IngestAuditRow
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.slf4j.LoggerFactory
import org.springframework.stereotype.Component
import java.time.Instant

/**
 * Пишет журнал батчей в `ingest_audit`.
 *
 * `inserted_rows` считается по каждой партиции отдельно: батч может содержать
 * записи из нескольких партиций, и одна и та же сумма в каждой строке журнала
 * завышала бы итог при сверке с Kafka.
 *
 * Аудит вспомогательный: если ClickHouse недоступен, ошибка аудита не должна
 * маскировать основную ошибку вставки. Поэтому запись аудита не пробрасывается.
 */
@Component
class IngestAuditWriter(
    private val client: ClickHouseClient,
) {
    private val log = LoggerFactory.getLogger(javaClass)

    fun record(
        topic: String,
        records: List<ConsumerRecord<String, String>>,
        insertedRowsByPartition: Map<Int, Long>,
        error: String?,
    ) {
        if (records.isEmpty()) return

        val recordedAt = Instant.now()
        val rows =
            records
                .groupBy { it.partition() }
                .map { (partition, batch) ->
                    IngestAuditRow(
                        loader = LOADER_NAME,
                        topic = topic,
                        partition = partition,
                        lastOffset = batch.maxOf { it.offset() },
                        batchRows = batch.size.toLong(),
                        insertedRows = insertedRowsByPartition[partition] ?: 0L,
                        status = if (error == null) STATUS_OK else STATUS_FAILED,
                        error = error?.take(MAX_ERROR_LENGTH),
                        recordedAt = recordedAt,
                    )
                }

        runCatching { client.insert(INGEST_AUDIT_TABLE, rows.map(TelemetryJson::toJson)) }
            .onFailure { log.warn("Не удалось записать ingest_audit для {}", topic, it) }
    }

    private companion object {
        const val LOADER_NAME = "clickhouse-loader"
        const val INGEST_AUDIT_TABLE = "ingest_audit"
        const val STATUS_OK = "ok"
        const val STATUS_FAILED = "failed"
        const val MAX_ERROR_LENGTH = 2000
    }
}
