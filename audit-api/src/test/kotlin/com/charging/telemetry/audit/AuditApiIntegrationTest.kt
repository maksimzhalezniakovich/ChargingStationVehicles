package com.charging.telemetry.audit

import com.charging.telemetry.audit.clickhouse.ClickHouseQueryClient
import com.charging.telemetry.audit.clickhouse.ClickHouseQueryException
import com.charging.telemetry.audit.config.ClickHouseProperties
import com.charging.telemetry.contracts.TelemetryJson
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.core.io.ClassPathResource
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.wait.strategy.Wait
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import org.testcontainers.postgresql.PostgreSQLContainer
import org.testcontainers.utility.DockerImageName
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = [
        "spring.datasource.hikari.read-only=false",
        "clickhouse.username=audit",
        "clickhouse.password=audit",
    ],
)
@Testcontainers
class AuditApiIntegrationTest {
    @LocalServerPort
    private var port: Int = 0

    @Autowired
    private lateinit var jdbcTemplate: JdbcTemplate

    private val httpClient = HttpClient.newHttpClient()

    @BeforeEach
    fun setUp() {
        val admin = adminClient()
        schemaStatements().forEach(admin::execute)
        admin.execute("CREATE USER IF NOT EXISTS audit IDENTIFIED BY 'audit'")
        admin.execute("GRANT SELECT ON telemetry.* TO audit")
        listOf("agg_hourly", "agg_daily", "agg_weekly", "agg_monthly").forEach {
            admin.execute("TRUNCATE TABLE telemetry.$it")
        }

        admin.execute(
            """
            INSERT INTO telemetry.agg_daily VALUES
            ('ST-1','CCS-01','2026-01-05 00:00:00','2026-01-06 00:00:00',
             3,300,3,90,110,60,3,25,4.5,2,['s1','s2'],1767571200000),
            ('ST-1','CCS-01','2026-01-06 00:00:00','2026-01-07 00:00:00',
             2,400,2,150,250,50,2,30,3.5,1,['s2'],1767657600000),
            ('ST-2','CCS-01','2026-01-05 00:00:00','2026-01-06 00:00:00',
             7,700,7,80,120,70,7,40,6.0,3,['s3'],1767571200000)
            """.trimIndent(),
        )
        admin.execute(
            """
            INSERT INTO telemetry.agg_weekly VALUES
            ('ST-1','CCS-01','2026-01-05 00:00:00','2026-01-12 00:00:00',
             5,700,5,90,250,110,5,30,8.0,3,['s1','s2'],1768176000000)
            """.trimIndent(),
        )

        jdbcTemplate.execute("DROP TABLE IF EXISTS connectors, stations, operators CASCADE")
        jdbcTemplate.execute("CREATE TABLE operators (id uuid PRIMARY KEY, code text, name text)")
        jdbcTemplate.execute(
            "CREATE TABLE stations (id uuid PRIMARY KEY, station_id text, operator_id uuid, status text)",
        )
        jdbcTemplate.execute(
            "CREATE TABLE connectors (id uuid PRIMARY KEY, station_id uuid, connector_id text, status text)",
        )
        jdbcTemplate.execute(
            "INSERT INTO operators VALUES ('00000000-0000-0000-0000-000000000001','demo','Demo Operator')",
        )
        jdbcTemplate.execute(
            "INSERT INTO stations VALUES ('00000000-0000-0000-0000-000000000002','ST-1'," +
                "'00000000-0000-0000-0000-000000000001','ACTIVE')",
        )
        jdbcTemplate.execute(
            "INSERT INTO connectors VALUES ('00000000-0000-0000-0000-000000000003'," +
                "'00000000-0000-0000-0000-000000000002','CCS-01','ACTIVE')",
        )
    }

    @Test
    fun `aggregates are filtered and metrics are calculated`() {
        val response =
            get(
                "/v1/aggregates?granularity=day&station_id=ST-1&from=2026-01-01&to=2026-01-10" +
                    "&metrics=event_count,voltage_avg_v,energy_kwh_sum",
            )

        assertEquals(200, response.statusCode())
        val body = TelemetryJson.mapper.readTree(response.body())
        assertEquals(2, body.path("items").size())
        val first = body.path("items").get(0)
        assertEquals("ST-1", first.path("station_id").asString())
        assertEquals(3, first.path("event_count").asInt())
        assertEquals(100.0, first.path("voltage_avg_v").asDouble())
        assertEquals(4.5, first.path("energy_kwh_sum").asDouble())
        assertTrue(first.path("temperature_max_c").isMissingNode)
        assertEquals("2026-01-05T00:00:00Z", first.path("window_start").asString())
    }

    @Test
    fun `pagination reports has_more`() {
        val firstPage =
            get("/v1/aggregates?granularity=day&station_id=ST-1&from=2026-01-01&to=2026-01-10&size=1&page=0")
        val secondPage =
            get("/v1/aggregates?granularity=day&station_id=ST-1&from=2026-01-01&to=2026-01-10&size=1&page=1")

        val first = TelemetryJson.mapper.readTree(firstPage.body())
        val second = TelemetryJson.mapper.readTree(secondPage.body())
        assertTrue(first.path("has_more").asBoolean())
        assertTrue(!second.path("has_more").asBoolean())
        assertEquals(
            "2026-01-05T00:00:00Z",
            first
                .path("items")
                .get(0)
                .path("window_start")
                .asString(),
        )
        assertEquals(
            "2026-01-06T00:00:00Z",
            second
                .path("items")
                .get(0)
                .path("window_start")
                .asString(),
        )
    }

    @Test
    fun `csv export contains the same rows as api`() {
        val query = "granularity=day&station_id=ST-1&from=2026-01-01&to=2026-01-10&metrics=event_count,energy_kwh_sum"
        val json = TelemetryJson.mapper.readTree(get("/v1/aggregates?$query").body())
        val csv = get("/v1/aggregates/export.csv?$query")

        assertEquals(200, csv.statusCode())
        assertTrue(
            csv
                .headers()
                .firstValue("Content-Type")
                .orElse("")
                .startsWith("text/csv"),
        )
        val lines =
            csv
                .body()
                .lineSequence()
                .filter { it.isNotBlank() }
                .toList()
        assertEquals(3, lines.size)
        assertTrue(lines[0].contains("station_id"))
        assertTrue(lines[0].contains("event_count"))
        assertTrue(lines[1].contains("ST-1"))
        assertEquals(json.path("items").size(), lines.size - 1)
        assertTrue(lines[1].contains("3"))
    }

    @Test
    fun `weekly granularity uses weekly table`() {
        val response = get("/v1/aggregates?granularity=week&station_id=ST-1&from=2026-01-01&to=2026-02-01")

        assertEquals(200, response.statusCode())
        val body = TelemetryJson.mapper.readTree(response.body())
        assertEquals(1, body.path("items").size())
        assertEquals(
            5,
            body
                .path("items")
                .get(0)
                .path("event_count")
                .asInt(),
        )
        assertEquals(
            2,
            body
                .path("items")
                .get(0)
                .path("session_count")
                .asInt(),
        )
    }

    @Test
    fun `stations are served from postgres registry`() {
        val response = get("/v1/stations")

        assertEquals(200, response.statusCode())
        val body = TelemetryJson.mapper.readTree(response.body())
        val station = body.path("items").get(0)
        assertEquals("ST-1", station.path("station_id").asString())
        assertEquals("demo", station.path("operator_code").asString())
        assertEquals(
            "CCS-01",
            station
                .path("connectors")
                .get(0)
                .path("connector_id")
                .asString(),
        )
    }

    @Test
    fun `unknown metric and too wide range are rejected`() {
        assertEquals(400, get("/v1/aggregates?metrics=unknown").statusCode())
        assertEquals(
            400,
            get("/v1/aggregates?granularity=hour&from=2026-01-01&to=2026-06-01").statusCode(),
        )
        assertEquals(400, get("/v1/aggregates?from=not-a-date").statusCode())
        assertEquals(400, get("/v1/aggregates?from=").statusCode())
    }

    @Test
    fun `audit clickhouse user cannot write`() {
        val auditClient =
            ClickHouseQueryClient(
                ClickHouseProperties(
                    url = clickHouseUrl(),
                    database = "telemetry",
                    username = "audit",
                    password = "audit",
                ),
            )

        assertFailsWith<ClickHouseQueryException> {
            auditClient.execute("CREATE TABLE telemetry.forbidden (x UInt8) ENGINE = Memory")
        }
        assertFailsWith<ClickHouseQueryException> {
            auditClient.execute("INSERT INTO telemetry.agg_daily SELECT * FROM telemetry.agg_daily LIMIT 1")
        }
    }

    @Test
    fun `openapi spec is available`() {
        val response = get("/v3/api-docs")

        assertEquals(200, response.statusCode())
        assertTrue(response.body().contains("/v1/aggregates"))
        assertTrue(response.body().contains("/v1/stations"))
    }

    private fun get(path: String): HttpResponse<String> =
        httpClient.send(
            HttpRequest.newBuilder(URI.create("http://localhost:$port$path")).GET().build(),
            HttpResponse.BodyHandlers.ofString(),
        )

    private fun adminClient(): ClickHouseQueryClient =
        ClickHouseQueryClient(
            ClickHouseProperties(
                url = clickHouseUrl(),
                database = "telemetry",
                username = "default",
                password = "charging",
            ),
        )

    private fun schemaStatements(): List<String> =
        ClassPathResource("schema/clickhouse-test.sql")
            .inputStream
            .bufferedReader()
            .use { it.readText() }
            .split(";")
            .map { it.trim() }
            .filter { it.isNotEmpty() }

    companion object {
        private fun clickHouseUrl(): String = "http://${clickhouse.host}:${clickhouse.getMappedPort(8123)}"

        @Container
        @JvmStatic
        val clickhouse: GenericContainer<*> =
            GenericContainer(DockerImageName.parse("clickhouse/clickhouse-server:26.9-alpine"))
                .withExposedPorts(8123)
                .withEnv("CLICKHOUSE_DB", "telemetry")
                .withEnv("CLICKHOUSE_USER", "default")
                .withEnv("CLICKHOUSE_PASSWORD", "charging")
                .withEnv("CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT", "1")
                .waitingFor(Wait.forHttp("/ping").forPort(8123))

        @Container
        @JvmStatic
        val postgres: PostgreSQLContainer =
            PostgreSQLContainer("postgres:17-alpine")
                .withDatabaseName("charging")
                .withUsername("charging")
                .withPassword("charging")

        @JvmStatic
        @DynamicPropertySource
        fun properties(registry: DynamicPropertyRegistry) {
            registry.add("spring.datasource.url", postgres::getJdbcUrl)
            registry.add("spring.datasource.username", postgres::getUsername)
            registry.add("spring.datasource.password", postgres::getPassword)
            registry.add("clickhouse.url") { clickHouseUrl() }
            registry.add("clickhouse.database") { "telemetry" }
        }
    }
}
