package com.charging.telemetry.loader.clickhouse

import com.charging.telemetry.contracts.model.AggregateRecord
import com.charging.telemetry.contracts.model.TelemetryEvent
import java.time.Instant

/**
 * Плоская строка `raw_events`: метрики из вложенного объекта подняты
 * на верхний уровень, чтобы совпасть с колонками ClickHouse.
 */
data class RawEventRow(
    val eventId: String,
    val stationId: String,
    val connectorId: String,
    val eventTs: Instant,
    val ingestedAt: Instant?,
    val schemaVersion: Int,
    val voltageV: Double?,
    val currentA: Double?,
    val powerKw: Double?,
    val temperatureC: Double?,
    val energyKwh: Double?,
    val state: String?,
    val sessionId: String?,
    val fastChargeCount: Int?,
    val errorCode: String?,
    val payloadHash: String?,
    val version: Long,
) {
    companion object {
        fun from(event: TelemetryEvent): RawEventRow {
            val metrics = event.metrics
            return RawEventRow(
                eventId = event.eventId,
                stationId = event.stationId,
                connectorId = event.connectorId,
                eventTs = event.eventTs,
                ingestedAt = event.ingestedAt,
                schemaVersion = event.schemaVersion,
                voltageV = metrics.voltageV,
                currentA = metrics.currentA,
                powerKw = metrics.powerKw,
                temperatureC = metrics.temperatureC,
                energyKwh = metrics.energyKwh,
                state = metrics.state?.name,
                sessionId = metrics.sessionId,
                fastChargeCount = metrics.fastChargeCount,
                errorCode = metrics.errorCode,
                payloadHash = event.payloadHash,
                version = (event.ingestedAt ?: event.eventTs).toEpochMilli(),
            )
        }
    }
}

data class AggregateRow(
    val stationId: String,
    val connectorId: String,
    val windowStart: Instant,
    val windowEnd: Instant,
    val eventCount: Long,
    val voltageSumV: Double,
    val voltageCount: Long,
    val voltageMinV: Double?,
    val voltageMaxV: Double?,
    val temperatureSumC: Double,
    val temperatureCount: Long,
    val temperatureMaxC: Double?,
    val energyKwhSum: Double,
    val fastChargeCount: Long,
    val sessionIds: List<String>,
    val version: Long,
) {
    companion object {
        fun from(record: AggregateRecord): AggregateRow =
            AggregateRow(
                stationId = record.stationId,
                connectorId = record.connectorId,
                windowStart = record.windowStart,
                windowEnd = record.windowEnd,
                eventCount = record.eventCount,
                voltageSumV = record.voltageSumV,
                voltageCount = record.voltageCount,
                voltageMinV = record.voltageMinV,
                voltageMaxV = record.voltageMaxV,
                temperatureSumC = record.temperatureSumC,
                temperatureCount = record.temperatureCount,
                temperatureMaxC = record.temperatureMaxC,
                energyKwhSum = record.energyKwhSum,
                fastChargeCount = record.fastChargeCount,
                sessionIds = record.sessionIds,
                // Время вставки, а не конец окна: исправляющий replay с тем же
                // ключом должен получить новую версию и заменить старую строку.
                version = Instant.now().toEpochMilli(),
            )
    }
}

data class IngestAuditRow(
    val loader: String,
    val topic: String,
    val partition: Int,
    val lastOffset: Long,
    val batchRows: Long,
    val insertedRows: Long,
    val status: String,
    val error: String?,
    val recordedAt: Instant,
)
