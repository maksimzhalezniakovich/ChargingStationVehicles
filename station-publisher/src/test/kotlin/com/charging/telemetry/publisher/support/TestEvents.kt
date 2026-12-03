package com.charging.telemetry.publisher.support

import com.charging.telemetry.contracts.TelemetryJson
import com.charging.telemetry.contracts.model.ConnectorState
import com.charging.telemetry.contracts.model.TelemetryEvent
import com.charging.telemetry.contracts.model.TelemetryMetrics
import java.time.Instant
import java.util.UUID

object TestEvents {
    fun event(
        eventId: String = UUID.randomUUID().toString(),
        stationId: String = "ST-000001",
    ): TelemetryEvent =
        TelemetryEvent(
            eventId = eventId,
            stationId = stationId,
            connectorId = "CCS-01",
            eventTs = Instant.parse("2026-12-03T10:15:30Z"),
            metrics =
                TelemetryMetrics(
                    voltageV = 400.0,
                    currentA = 50.0,
                    powerKw = 20.0,
                    temperatureC = 35.0,
                    state = ConnectorState.CHARGING,
                ),
        )

    fun eventId(body: String): String = TelemetryJson.fromJson<TelemetryEvent>(body).eventId
}
