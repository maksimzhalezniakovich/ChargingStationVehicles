package com.charging.telemetry.contracts.model

import com.fasterxml.jackson.annotation.JsonInclude

@JsonInclude(JsonInclude.Include.NON_NULL)
data class TelemetryMetrics(
    /** Напряжение на коннекторе, В. */
    val voltageV: Double? = null,
    /** Сила тока, А. */
    val currentA: Double? = null,
    /** Мощность, кВт. */
    val powerKw: Double? = null,
    /** Температура батареи или коннектора, °C. */
    val temperatureC: Double? = null,
    /** Переданная энергия за интервал между событиями, кВт·ч (не кумулятив сессии). */
    val energyKwh: Double? = null,
    val state: ConnectorState? = null,
    val sessionId: String? = null,
    /** Количество быстрых зарядок в отчётном интервале станции. */
    val fastChargeCount: Int? = null,
    val errorCode: String? = null,
)
