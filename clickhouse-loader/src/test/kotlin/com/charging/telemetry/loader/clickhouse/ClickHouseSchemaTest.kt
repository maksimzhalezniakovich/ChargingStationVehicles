package com.charging.telemetry.loader.clickhouse

import com.charging.telemetry.contracts.TelemetryJson
import com.charging.telemetry.contracts.model.AggregateRecord
import com.charging.telemetry.contracts.model.TelemetryEvent
import com.charging.telemetry.contracts.model.TelemetryMetrics
import com.charging.telemetry.loader.config.ClickHouseProperties
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.wait.strategy.Wait
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import org.testcontainers.utility.DockerImageName
import java.time.Instant
import kotlin.test.assertEquals
import kotlin.test.assertTrue

@Testcontainers
class ClickHouseSchemaTest {
    private lateinit var client: ClickHouseClient

    @BeforeEach
    fun setUp() {
        val properties = properties()
        client = ClickHouseClient(properties)
        ClickHouseSchemaInitializer(client, properties).statements().forEach(client::execute)
    }

    @Test
    fun `schema creates all tables with ttl`() {
        val tables = client.query("SHOW TABLES FROM telemetry")
        listOf("raw_events", "agg_hourly", "agg_daily", "agg_weekly", "agg_monthly", "ingest_audit")
            .forEach { assertTrue(tables.contains(it), "Нет таблицы $it") }

        assertTrue(createStatement("raw_events").contains("toIntervalDay(7)"))
        assertTrue(createStatement("agg_hourly").contains("toIntervalYear(3)"))
        assertTrue(createStatement("agg_monthly").contains("toIntervalYear(3)"))
    }

    @Test
    fun `raw events and aggregates collapse duplicates by key`() {
        val event =
            TelemetryEvent(
                eventId = "event-1",
                stationId = "ST-1",
                connectorId = "CCS-01",
                eventTs = Instant.now().minusSeconds(3600),
                ingestedAt = Instant.now(),
                metrics = TelemetryMetrics(voltageV = 100.0, energyKwh = 1.5, sessionId = "s1"),
            )
        val first = TelemetryJson.toJson(RawEventRow.from(event))
        val second = TelemetryJson.toJson(RawEventRow.from(event).copy(version = event.ingestedAt!!.toEpochMilli() + 1))

        client.insert("raw_events", listOf(first, second))
        assertEquals(1L, client.query("SELECT count() FROM telemetry.raw_events FINAL").trim().toLong())

        val aggregate = aggregateRecord("ST-1", "2026-01-05T10:00:00Z", eventCount = 2)
        val row = AggregateRow.from(aggregate)
        client.insert("agg_hourly", listOf(TelemetryJson.toJson(row), TelemetryJson.toJson(row)))
        assertEquals(1L, client.query("SELECT count() FROM telemetry.agg_hourly FINAL").trim().toLong())
    }

    @Test
    fun `weekly rollup sums daily aggregates and unions sessions`() {
        val dayOne = aggregateRecord("ST-1", "2026-01-05T00:00:00Z", eventCount = 2, sessions = listOf("s1"))
        val dayTwo = aggregateRecord("ST-1", "2026-01-06T00:00:00Z", eventCount = 3, sessions = listOf("s1", "s2"))
        client.insert(
            "agg_daily",
            listOf(TelemetryJson.toJson(AggregateRow.from(dayOne)), TelemetryJson.toJson(AggregateRow.from(dayTwo))),
        )

        RollupJob(
            client,
            properties().copy(
                rollups = ClickHouseProperties.Rollups(weeklyLookbackDays = 3650, monthlyLookbackDays = 3650),
            ),
        ).recompute()

        val result =
            client
                .query(
                    """
                    SELECT event_count, session_ids, period_start
                    FROM telemetry.agg_weekly FINAL
                    WHERE station_id = 'ST-1'
                    """.trimIndent(),
                ).trim()

        assertTrue(result.contains("5"), "Ожидался event_count=5: $result")
        assertTrue(result.contains("s2"), "Ожидались обе сессии: $result")
    }

    private fun createStatement(table: String): String =
        client
            .query("SHOW CREATE TABLE telemetry.$table")
            .replace("\\n", "\n")

    private fun aggregateRecord(
        stationId: String,
        windowStart: String,
        eventCount: Long,
        sessions: List<String> = emptyList(),
    ): AggregateRecord {
        val start = Instant.parse(windowStart)
        val end = start.plusSeconds(3600)
        return AggregateRecord(
            stationId = stationId,
            connectorId = "CCS-01",
            granularity = "day",
            windowStart = start,
            windowEnd = end,
            eventCount = eventCount,
            voltageSumV = 100.0 * eventCount,
            voltageCount = eventCount,
            voltageAvgV = 100.0,
            voltageMinV = 100.0,
            voltageMaxV = 100.0,
            temperatureSumC = 0.0,
            temperatureCount = 0,
            temperatureAvgC = null,
            temperatureMaxC = null,
            energyKwhSum = 1.5 * eventCount,
            fastChargeCount = 0,
            sessionCount = sessions.size,
            sessionIds = sessions,
        )
    }

    private fun properties(): ClickHouseProperties =
        ClickHouseProperties(
            url = "http://${clickhouse.host}:${clickhouse.getMappedPort(8123)}",
            database = "telemetry",
            password = "charging",
        )

    companion object {
        @Container
        @JvmStatic
        val clickhouse: GenericContainer<*> =
            GenericContainer(DockerImageName.parse("clickhouse/clickhouse-server:26.9-alpine"))
                .withExposedPorts(8123)
                .withEnv("CLICKHOUSE_DB", "telemetry")
                .withEnv("CLICKHOUSE_USER", "default")
                .withEnv("CLICKHOUSE_PASSWORD", "charging")
                .waitingFor(Wait.forHttp("/ping").forPort(8123))
    }
}
