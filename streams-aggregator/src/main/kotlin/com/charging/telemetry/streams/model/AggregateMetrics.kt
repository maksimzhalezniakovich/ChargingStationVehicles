package com.charging.telemetry.streams.model

import com.charging.telemetry.contracts.model.TelemetryEvent

/**
 * Накопительное состояние оконного агрегата.
 *
 * Хранит суммы и счётчики, чтобы средние можно было корректно пересчитывать
 * при слиянии часовых агрегатов в суточные, а затем — в ClickHouse.
 * `sessionIds` хранится как множество: объединение даёт точное число
 * уникальных сессий за окно, а не сумму уникальных значений по часам.
 */
data class AggregateMetrics(
    val eventCount: Long = 0,
    val voltageSum: Double = 0.0,
    val voltageCount: Long = 0,
    val voltageMin: Double? = null,
    val voltageMax: Double? = null,
    val temperatureSum: Double = 0.0,
    val temperatureCount: Long = 0,
    val temperatureMax: Double? = null,
    val energyKwhSum: Double = 0.0,
    val fastChargeCount: Long = 0,
    val sessionIds: Set<String> = emptySet(),
) {
    fun add(event: TelemetryEvent): AggregateMetrics {
        val metrics = event.metrics
        return copy(
            eventCount = eventCount + 1,
            voltageSum = voltageSum + (metrics.voltageV ?: 0.0),
            voltageCount = voltageCount + if (metrics.voltageV == null) 0 else 1,
            voltageMin = minOfNullable(voltageMin, metrics.voltageV),
            voltageMax = maxOfNullable(voltageMax, metrics.voltageV),
            temperatureSum = temperatureSum + (metrics.temperatureC ?: 0.0),
            temperatureCount = temperatureCount + if (metrics.temperatureC == null) 0 else 1,
            temperatureMax = maxOfNullable(temperatureMax, metrics.temperatureC),
            energyKwhSum = energyKwhSum + (metrics.energyKwh ?: 0.0),
            fastChargeCount = fastChargeCount + (metrics.fastChargeCount ?: 0),
            sessionIds = metrics.sessionId?.let { sessionIds + it } ?: sessionIds,
        )
    }

    fun merge(other: AggregateMetrics): AggregateMetrics =
        AggregateMetrics(
            eventCount = eventCount + other.eventCount,
            voltageSum = voltageSum + other.voltageSum,
            voltageCount = voltageCount + other.voltageCount,
            voltageMin = minOfNullable(voltageMin, other.voltageMin),
            voltageMax = maxOfNullable(voltageMax, other.voltageMax),
            temperatureSum = temperatureSum + other.temperatureSum,
            temperatureCount = temperatureCount + other.temperatureCount,
            temperatureMax = maxOfNullable(temperatureMax, other.temperatureMax),
            energyKwhSum = energyKwhSum + other.energyKwhSum,
            fastChargeCount = fastChargeCount + other.fastChargeCount,
            sessionIds = sessionIds + other.sessionIds,
        )

    private companion object {
        fun minOfNullable(
            left: Double?,
            right: Double?,
        ): Double? =
            when {
                left == null -> right
                right == null -> left
                else -> minOf(left, right)
            }

        fun maxOfNullable(
            left: Double?,
            right: Double?,
        ): Double? =
            when {
                left == null -> right
                right == null -> left
                else -> maxOf(left, right)
            }
    }
}
