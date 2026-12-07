package com.charging.telemetry.streams.topology

import com.charging.telemetry.contracts.TelemetryJson
import com.charging.telemetry.contracts.model.AggregateRecord
import com.charging.telemetry.contracts.model.TelemetryEvent
import com.charging.telemetry.contracts.model.TelemetryMetrics
import com.charging.telemetry.streams.config.StreamsProperties
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.apache.kafka.common.serialization.Serdes
import org.apache.kafka.streams.StreamsBuilder
import org.apache.kafka.streams.StreamsConfig
import org.apache.kafka.streams.TestInputTopic
import org.apache.kafka.streams.TestOutputTopic
import org.apache.kafka.streams.TopologyTestDriver
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Path
import java.time.Duration
import java.time.Instant
import java.util.Properties
import java.util.UUID
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class TelemetryTopologyTest {
    @TempDir
    lateinit var stateDir: Path

    private lateinit var driver: TopologyTestDriver
    private lateinit var raw: TestInputTopic<String, String>
    private lateinit var hourly: TestOutputTopic<String, String>
    private lateinit var daily: TestOutputTopic<String, String>
    private lateinit var meterRegistry: SimpleMeterRegistry

    private val properties =
        StreamsProperties(
            rawTopic = "test.raw",
            hourlyTopic = "test.hourly",
            dailyTopic = "test.daily",
            dedupeRetention = Duration.ofHours(24),
            dedupeWindow = Duration.ofMinutes(1),
            windowSize = Duration.ofMinutes(1),
            grace = Duration.ofSeconds(10),
            dailyGrace = Duration.ofMinutes(2),
        )

    @BeforeEach
    fun setUp() {
        meterRegistry = SimpleMeterRegistry()
        val config =
            Properties().apply {
                put(StreamsConfig.APPLICATION_ID_CONFIG, "test-${UUID.randomUUID()}")
                put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:1234")
                put(StreamsConfig.STATE_DIR_CONFIG, stateDir.toString())
                put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde::class.java.name)
                put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde::class.java.name)
            }
        val topology = TelemetryTopology(properties, meterRegistry).build(StreamsBuilder())
        driver = TopologyTestDriver(topology, config)
        raw = driver.createInputTopic(properties.rawTopic, Serdes.String().serializer(), Serdes.String().serializer())
        hourly =
            driver.createOutputTopic(
                properties.hourlyTopic,
                Serdes.String().deserializer(),
                Serdes.String().deserializer(),
            )
        daily =
            driver.createOutputTopic(
                properties.dailyTopic,
                Serdes.String().deserializer(),
                Serdes.String().deserializer(),
            )
    }

    @AfterEach
    fun tearDown() {
        driver.close()
    }

    @Test
    fun `duplicate event does not double count`() {
        val event = event(id = "event-1", ts = BASE.plusSeconds(10))

        pipe(event)
        pipe(event)
        advanceTo(BASE.plusSeconds(120))

        val records = hourlyRecords().filter { it.windowStart == BASE }
        assertEquals(1, records.size)
        assertEquals(1, records.single().eventCount)
        assertEquals(1.0, meterRegistry.counter("streams.dedupe.duplicates").count())
    }

    @Test
    fun `hourly aggregate computes sums, averages, min, max and sessions`() {
        pipe(
            event(
                ts = BASE.plusSeconds(10),
                voltage = 100.0,
                temperature = 20.0,
                energyKwh = 1.5,
                sessionId = "session-1",
                fastChargeCount = 1,
            ),
        )
        pipe(
            event(
                ts = BASE.plusSeconds(20),
                voltage = 200.0,
                temperature = 30.0,
                energyKwh = 2.5,
                sessionId = "session-2",
                fastChargeCount = 2,
            ),
        )

        advanceTo(BASE.plusSeconds(120))

        val aggregate = hourlyRecords().single { it.windowStart == BASE }
        assertEquals(2, aggregate.eventCount)
        assertEquals(150.0, aggregate.voltageAvgV)
        assertEquals(100.0, aggregate.voltageMinV)
        assertEquals(200.0, aggregate.voltageMaxV)
        assertEquals(25.0, aggregate.temperatureAvgC)
        assertEquals(30.0, aggregate.temperatureMaxC)
        assertEquals(4.0, aggregate.energyKwhSum)
        assertEquals(3, aggregate.fastChargeCount)
        assertEquals(2, aggregate.sessionCount)
        assertEquals(listOf("session-1", "session-2"), aggregate.sessionIds)
        assertEquals("hour", aggregate.granularity)
    }

    @Test
    fun `late event within grace is counted`() {
        pipe(event(ts = BASE.plusSeconds(30)))
        // Переводим stream time в grace-период, но окно ещё не закрыто.
        advanceTo(BASE.plusSeconds(65))
        pipe(event(ts = BASE.plusSeconds(40)))

        advanceTo(BASE.plusSeconds(120))

        val aggregate = hourlyRecords().single { it.windowStart == BASE }
        assertEquals(2, aggregate.eventCount)
    }

    @Test
    fun `late event after window close is dropped`() {
        pipe(event(ts = BASE.plusSeconds(30)))
        advanceTo(BASE.plusSeconds(120))
        assertEquals(1, hourlyRecords().single { it.windowStart == BASE }.eventCount)

        pipe(event(ts = BASE.plusSeconds(40)))

        assertTrue(hourlyRecords().none { it.windowStart == BASE })
    }

    @Test
    fun `daily rollup merges hourly aggregates and unions sessions`() {
        pipe(
            event(
                ts = BASE.plusSeconds(600),
                energyKwh = 1.0,
                voltage = 100.0,
                sessionId = "session-1",
            ),
        )
        pipe(
            event(
                ts = BASE.plusSeconds(4200),
                energyKwh = 2.0,
                voltage = 200.0,
                sessionId = "session-1",
            ),
        )
        pipe(
            event(
                ts = BASE.plusSeconds(4300),
                energyKwh = 3.0,
                sessionId = "session-2",
            ),
        )

        // Первый tick создаёт часовой агрегат следующего дня, второй — закрывает его,
        // чтобы stream time суточного агрегатора перешёл границу суток.
        advanceTo(BASE.plusSeconds(26 * 3600))
        advanceTo(BASE.plusSeconds(28 * 3600))

        val aggregate = dailyRecords().single { it.windowStart == BASE }
        assertEquals("day", aggregate.granularity)
        assertEquals(3, aggregate.eventCount)
        assertEquals(6.0, aggregate.energyKwhSum)
        assertEquals(2, aggregate.sessionCount)
        assertEquals(listOf("session-1", "session-2"), aggregate.sessionIds)
        assertEquals(150.0, aggregate.voltageAvgV)
    }

    @Test
    fun `invalid json is skipped and counted`() {
        raw.pipeInput("ST-1", "{not-json", BASE.toEpochMilli())
        advanceTo(BASE.plusSeconds(120))

        assertTrue(hourlyRecords().none { it.windowStart == BASE })
        assertEquals(1.0, meterRegistry.counter("streams.raw.parse_errors").count())
    }

    private fun pipe(event: TelemetryEvent) {
        raw.pipeInput(event.stationId, TelemetryJson.toJson(event), event.eventTs.toEpochMilli())
    }

    /**
     * Продвигает stream time, отправляя служебное событие другой станции:
     * так закрываются окна и suppress отдаёт результат.
     */
    private fun advanceTo(instant: Instant) {
        pipe(event(id = "tick-${UUID.randomUUID()}", stationId = "ST-TICK", ts = instant))
    }

    private fun hourlyRecords(): List<AggregateRecord> = records(hourly)

    private fun dailyRecords(): List<AggregateRecord> = records(daily)

    private fun records(topic: TestOutputTopic<String, String>): List<AggregateRecord> =
        topic.readKeyValuesToList().mapNotNull { record ->
            record.value?.let { TelemetryJson.mapper.readValue(it, AggregateRecord::class.java) }
        }

    private fun event(
        id: String = UUID.randomUUID().toString(),
        stationId: String = "ST-1",
        connectorId: String = "CCS-01",
        ts: Instant,
        voltage: Double? = null,
        temperature: Double? = null,
        energyKwh: Double? = null,
        sessionId: String? = null,
        fastChargeCount: Int? = null,
    ): TelemetryEvent =
        TelemetryEvent(
            eventId = id,
            stationId = stationId,
            connectorId = connectorId,
            eventTs = ts,
            metrics =
                TelemetryMetrics(
                    voltageV = voltage,
                    temperatureC = temperature,
                    energyKwh = energyKwh,
                    sessionId = sessionId,
                    fastChargeCount = fastChargeCount,
                ),
        )

    private companion object {
        val BASE: Instant = Instant.parse("2026-01-01T00:00:00Z")
    }
}
