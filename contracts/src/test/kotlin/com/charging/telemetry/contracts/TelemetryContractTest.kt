package com.charging.telemetry.contracts

import com.charging.telemetry.contracts.model.ConnectorState
import com.charging.telemetry.contracts.model.TelemetryEvent
import com.charging.telemetry.contracts.model.TelemetryMetrics
import java.time.Instant
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class TelemetryContractTest {
    private val sample =
        TelemetryEvent(
            eventId = "3fa85f64-5717-4562-b3fc-2c963f66afa6",
            stationId = "ST-001",
            connectorId = "CCS-1",
            eventTs = Instant.parse("2026-12-03T10:15:30Z"),
            metrics =
                TelemetryMetrics(
                    voltageV = 398.4,
                    currentA = 62.1,
                    powerKw = 24.7,
                    temperatureC = 41.2,
                    energyKwh = 12.35,
                    state = ConnectorState.CHARGING,
                    sessionId = "session-1",
                    fastChargeCount = 3,
                ),
        )

    @Test
    fun `valid event passes schema validation`() {
        assertEquals(emptyList(), TelemetryContract.validate(sample))
    }

    @Test
    fun `event survives json round trip`() {
        val json = TelemetryJson.toJson(sample)

        assertEquals(sample, TelemetryJson.fromJson<TelemetryEvent>(json))
    }

    @Test
    fun `missing event id is rejected`() {
        val json =
            """
            {
              "station_id": "ST-001",
              "connector_id": "CCS-1",
              "event_ts": "2026-12-03T10:15:30Z",
              "schema_version": 1
            }
            """.trimIndent()

        assertTrue(TelemetryContract.validateJson(json).isNotEmpty())
    }

    @Test
    fun `metrics out of range are rejected`() {
        val invalid = sample.copy(metrics = sample.metrics.copy(voltageV = 5000.0))

        assertTrue(TelemetryContract.validate(invalid).isNotEmpty())
    }

    @Test
    fun `unknown top level field is rejected`() {
        val json =
            """
            {
              "event_id": "3fa85f64-5717-4562-b3fc-2c963f66afa6",
              "station_id": "ST-001",
              "connector_id": "CCS-1",
              "event_ts": "2026-12-03T10:15:30Z",
              "schema_version": 1,
              "unexpected": 1
            }
            """.trimIndent()

        assertTrue(TelemetryContract.validateJson(json).isNotEmpty())
    }
}
