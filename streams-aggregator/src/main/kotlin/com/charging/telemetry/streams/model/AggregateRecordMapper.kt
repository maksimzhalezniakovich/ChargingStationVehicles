package com.charging.telemetry.streams.model

import com.charging.telemetry.contracts.model.AggregateRecord
import java.time.Instant

/**
 * Преобразует накопительное состояние окна в контрактную запись для Kafka.
 */
fun AggregateMetrics.toRecord(
    stationId: String,
    connectorId: String,
    granularity: String,
    windowStart: Instant,
    windowEnd: Instant,
): AggregateRecord =
    AggregateRecord(
        stationId = stationId,
        connectorId = connectorId,
        granularity = granularity,
        windowStart = windowStart,
        windowEnd = windowEnd,
        eventCount = eventCount,
        voltageSumV = voltageSum,
        voltageCount = voltageCount,
        voltageAvgV = voltageSum.average(voltageCount),
        voltageMinV = voltageMin,
        voltageMaxV = voltageMax,
        temperatureSumC = temperatureSum,
        temperatureCount = temperatureCount,
        temperatureAvgC = temperatureSum.average(temperatureCount),
        temperatureMaxC = temperatureMax,
        energyKwhSum = energyKwhSum,
        fastChargeCount = fastChargeCount,
        sessionCount = sessionIds.size,
        sessionIds = sessionIds.sorted(),
    )

private fun Double.average(count: Long): Double? = if (count == 0L) null else this / count
