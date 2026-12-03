package com.charging.telemetry.contracts.model

import com.fasterxml.jackson.annotation.JsonInclude
import tools.jackson.databind.JsonNode
import java.time.Instant

/**
 * Одно измерение телеметрии, отправленное станцией.
 *
 * Обязательные поля фиксируют идентичность события и станции, остальные
 * измерения опциональны, чтобы одна и та же схема подходила разным моделям
 * зарядных станций.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
data class TelemetryEvent(
    /** UUID события. Используется для дедупликации на всём пути. */
    val eventId: String,
    val stationId: String,
    val connectorId: String,
    /** Время измерения на станции (UTC, ISO-8601). */
    val eventTs: Instant,
    /** Версия контракта события. Сейчас поддерживается версия 1. */
    val schemaVersion: Int = SCHEMA_VERSION,
    /** Время приёма события ingestion-сервисом. Заполняется на ingress. */
    val ingestedAt: Instant? = null,
    /** SHA-256 от исходного payload. Заполняется на ingress. */
    val payloadHash: String? = null,
    val metrics: TelemetryMetrics = TelemetryMetrics(),
    /** Расширяемый набор полей для будущих моделей станций. */
    val extra: Map<String, JsonNode> = emptyMap(),
) {
    companion object {
        const val SCHEMA_VERSION: Int = 1
    }
}
