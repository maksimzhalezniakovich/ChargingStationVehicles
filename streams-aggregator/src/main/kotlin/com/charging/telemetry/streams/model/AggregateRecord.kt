package com.charging.telemetry.streams.model

import com.fasterxml.jackson.annotation.JsonInclude
import java.time.Instant

/**
 * Запись агрегата, которая уходит в Kafka и затем загружается в ClickHouse.
 *
 * В отличие от [AggregateMetrics], здесь есть идентичность окна и готовые
 * средние значения. Суммы и счётчики сохранены, чтобы недельные и месячные
 * роллапы в ClickHouse считались без потери точности.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
data class AggregateRecord(
    val stationId: String,
    val connectorId: String,
    /** `hour` или `day`. */
    val granularity: String,
    val windowStart: Instant,
    val windowEnd: Instant,
    val eventCount: Long,
    val voltageSumV: Double,
    val voltageCount: Long,
    val voltageAvgV: Double?,
    val voltageMinV: Double?,
    val voltageMaxV: Double?,
    val temperatureSumC: Double,
    val temperatureCount: Long,
    val temperatureAvgC: Double?,
    val temperatureMaxC: Double?,
    val energyKwhSum: Double,
    val fastChargeCount: Long,
    val sessionCount: Int,
    val sessionIds: List<String>,
) {
    companion object {
        fun from(
            stationId: String,
            connectorId: String,
            granularity: String,
            windowStart: Instant,
            windowEnd: Instant,
            metrics: AggregateMetrics,
        ): AggregateRecord =
            AggregateRecord(
                stationId = stationId,
                connectorId = connectorId,
                granularity = granularity,
                windowStart = windowStart,
                windowEnd = windowEnd,
                eventCount = metrics.eventCount,
                voltageSumV = metrics.voltageSum,
                voltageCount = metrics.voltageCount,
                voltageAvgV = metrics.voltageSum.average(metrics.voltageCount),
                voltageMinV = metrics.voltageMin,
                voltageMaxV = metrics.voltageMax,
                temperatureSumC = metrics.temperatureSum,
                temperatureCount = metrics.temperatureCount,
                temperatureAvgC = metrics.temperatureSum.average(metrics.temperatureCount),
                temperatureMaxC = metrics.temperatureMax,
                energyKwhSum = metrics.energyKwhSum,
                fastChargeCount = metrics.fastChargeCount,
                sessionCount = metrics.sessionIds.size,
                sessionIds = metrics.sessionIds.sorted(),
            )

        private fun Double.average(count: Long): Double? = if (count == 0L) null else this / count
    }
}
