package com.charging.telemetry.streams.topology

import com.charging.telemetry.contracts.TelemetryJson
import com.charging.telemetry.contracts.model.TelemetryEvent
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.junit.jupiter.api.Test
import java.time.Instant
import kotlin.test.assertTrue

class TelemetryTimestampExtractorTest {
    private val extractor = TelemetryTimestampExtractor(maxFutureSkewMs = 300_000)

    @Test
    fun `future event timestamp is clamped to allowed skew`() {
        val now = System.currentTimeMillis()
        val event =
            TelemetryEvent(
                eventId = "4f0c9f1e-6d5e-4f0e-9d3a-2b1c0d9e8f7a",
                stationId = "ST-1",
                connectorId = "CCS-01",
                eventTs = Instant.ofEpochMilli(now + 7 * 24 * 60 * 60 * 1000L),
            )
        val record =
            ConsumerRecord<Any, Any>(
                "telemetry.raw",
                0,
                0L,
                null,
                TelemetryJson.toJson(event) as Any,
            )

        val timestamp = extractor.extract(record, -1L)

        assertTrue(timestamp <= System.currentTimeMillis() + 300_000 + 1_000)
    }

    @Test
    fun `broken json falls back to non-negative timestamp`() {
        val record = ConsumerRecord<Any, Any>("telemetry.raw", 0, 0L, null, "not-json" as Any)

        val timestamp = extractor.extract(record, -1L)

        assertTrue(timestamp >= 0)
    }
}
