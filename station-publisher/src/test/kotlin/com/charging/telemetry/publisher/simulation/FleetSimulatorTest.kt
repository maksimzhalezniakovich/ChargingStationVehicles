package com.charging.telemetry.publisher.simulation

import com.charging.telemetry.contracts.TelemetryContract
import java.time.Clock
import java.time.Instant
import java.time.ZoneOffset
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class FleetSimulatorTest {
    private val fixedInstant = Instant.parse("2026-12-03T12:00:00Z")
    private val clock = Clock.fixed(fixedInstant, ZoneOffset.UTC)

    @Test
    fun `generates schema-valid events for the whole fleet`() {
        val simulator =
            FleetSimulator(
                stationCount = 10,
                connectorsPerStation = 1,
                fastConnectorRatio = 0.3,
                loadProfile = LoadProfile(LoadProfileType.CONSTANT),
                clock = clock,
                randomSeed = 42,
            )

        val events = (1..500).map { simulator.nextEvent(1.0) }

        assertEquals(500, events.map { it.eventId }.toSet().size)
        assertEquals(10, events.map { it.stationId }.toSet().size)
        assertTrue(events.all { it.eventTs == fixedInstant })
        events.forEach { event ->
            assertEquals(emptyList(), TelemetryContract.validate(event))
            val metrics = event.metrics
            assertTrue(metrics.voltageV!! in 200.0..500.0, "voltage=${metrics.voltageV}")
            assertTrue(metrics.currentA!! in 0.0..500.0, "current=${metrics.currentA}")
            assertTrue(metrics.powerKw!! in 0.0..200.0, "power=${metrics.powerKw}")
            assertTrue(metrics.temperatureC!! in 15.0..80.0, "temperature=${metrics.temperatureC}")
            assertTrue(metrics.energyKwh == null || metrics.energyKwh!! >= 0.0)
        }
    }

    @Test
    fun `day profile is quieter at night than at noon`() {
        val profile = LoadProfile(LoadProfileType.DAY)

        val midnight = profile.activityFactor(Instant.parse("2026-12-03T00:00:00Z"))
        val noon = profile.activityFactor(Instant.parse("2026-12-03T12:00:00Z"))

        assertTrue(noon > midnight, "noon=$noon, midnight=$midnight")
        assertEquals(1.0, noon, 0.0001)
    }

    @Test
    fun `constant profile always returns one`() {
        val profile = LoadProfile(LoadProfileType.CONSTANT)

        assertEquals(1.0, profile.activityFactor(fixedInstant))
    }
}
