package com.charging.telemetry.contracts.model

import com.fasterxml.jackson.annotation.JsonInclude
import java.time.Instant

/**
 * Контракт записи агрегата в Kafka.
 *
 * Общий для streams-aggregator (производитель) и clickhouse-loader (потребитель),
 * поэтому живёт в contracts. Суммы и счётчики сохранены рядом со средними:
 * по ним ClickHouse строит недельные и месячные роллапы без потери точности.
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
)
