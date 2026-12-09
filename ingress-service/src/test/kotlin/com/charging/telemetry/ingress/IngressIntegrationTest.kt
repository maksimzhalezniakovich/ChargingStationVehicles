package com.charging.telemetry.ingress

import com.charging.telemetry.contracts.TelemetryJson
import com.charging.telemetry.contracts.model.TelemetryEvent
import io.micrometer.core.instrument.MeterRegistry
import org.apache.kafka.clients.admin.AdminClient
import org.apache.kafka.clients.admin.AdminClientConfig
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.config.ConfigResource
import org.apache.kafka.common.serialization.StringDeserializer
import org.awaitility.Awaitility.await
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import org.testcontainers.kafka.KafkaContainer
import org.testcontainers.postgresql.PostgreSQLContainer
import org.testcontainers.utility.DockerImageName
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.time.Instant
import java.util.UUID
import java.util.concurrent.TimeUnit
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = [
        "ingress.rate-limit.requests-per-second=1",
        "ingress.rate-limit.burst=2",
        "ingress.monitoring.interval=1s",
    ],
)
@Testcontainers
class IngressIntegrationTest {
    @LocalServerPort
    private var port: Int = 0

    @Autowired
    private lateinit var jdbcTemplate: JdbcTemplate

    @Autowired
    private lateinit var meterRegistry: MeterRegistry

    private val httpClient = HttpClient.newHttpClient()

    @Test
    fun `registry is seeded with demo stations and key`() {
        val stations = requireNotNull(jdbcTemplate.queryForObject("SELECT count(*) FROM stations", Long::class.java))
        val keys = requireNotNull(jdbcTemplate.queryForObject("SELECT count(*) FROM api_keys", Long::class.java))

        assertTrue(stations >= 1500)
        assertTrue(keys >= 1)
    }

    @Test
    fun `kafka topics have expected retention, replication and partition count`() {
        AdminClient
            .create(mapOf(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG to kafka.bootstrapServers))
            .use { admin ->
                val descriptions =
                    admin
                        .describeTopics(listOf("telemetry.raw", "telemetry.dlq"))
                        .allTopicNames()
                        .get(10, TimeUnit.SECONDS)
                val raw = descriptions.getValue("telemetry.raw")
                val dlq = descriptions.getValue("telemetry.dlq")

                assertEquals(12, raw.partitions().size)
                assertEquals(3, dlq.partitions().size)
                assertEquals(
                    1,
                    raw
                        .partitions()
                        .first()
                        .replicas()
                        .size,
                )

                val rawResource = ConfigResource(ConfigResource.Type.TOPIC, "telemetry.raw")
                val dlqResource = ConfigResource(ConfigResource.Type.TOPIC, "telemetry.dlq")
                val configs =
                    admin
                        .describeConfigs(listOf(rawResource, dlqResource))
                        .all()
                        .get(10, TimeUnit.SECONDS)

                val rawConfig = configs.getValue(rawResource)
                assertEquals("604800000", rawConfig.get("retention.ms").value())
                assertEquals("1", rawConfig.get("min.insync.replicas").value())
                assertEquals("zstd", rawConfig.get("compression.type").value())

                val dlqConfig = configs.getValue(dlqResource)
                assertEquals("1209600000", dlqConfig.get("retention.ms").value())
                assertEquals("1", dlqConfig.get("min.insync.replicas").value())
            }
    }

    @Test
    fun `kafka topic metrics are exposed`() {
        await().atMost(Duration.ofSeconds(15)).untilAsserted {
            assertEquals(
                12.0,
                meterRegistry
                    .get("kafka.topic.partitions")
                    .tag("topic", "telemetry.raw")
                    .gauge()
                    .value(),
            )
            assertEquals(
                1.0,
                meterRegistry
                    .get("kafka.topic.replication_factor")
                    .tag("topic", "telemetry.raw")
                    .gauge()
                    .value(),
            )
            assertEquals(
                0.0,
                meterRegistry
                    .get("kafka.topic.under_replicated_partitions")
                    .tag("topic", "telemetry.raw")
                    .gauge()
                    .value(),
            )
        }
    }

    @Test
    fun `valid event is accepted and enriched in kafka`() {
        val event = event(stationId = "ST-000001")
        val response = post(TelemetryJson.toJson(event))

        assertEquals(202, response.statusCode())
        assertTrue(response.body().contains(event.eventId))

        val record = consumeUntil("telemetry.raw", "ST-000001")
        assertNotNull(record)
        val enriched = TelemetryJson.fromJson<TelemetryEvent>(record.value())
        assertEquals(event.eventId, enriched.eventId)
        assertNotNull(enriched.ingestedAt)
        assertTrue(Regex("^[a-f0-9]{64}$").matches(enriched.payloadHash.orEmpty()))
    }

    @Test
    fun `missing API key is rejected`() {
        val response = post(TelemetryJson.toJson(event(stationId = "ST-000010")), apiKey = null)

        assertEquals(401, response.statusCode())
    }

    @Test
    fun `wrong API key is rejected`() {
        val response = post(TelemetryJson.toJson(event(stationId = "ST-000011")), apiKey = "wrong-key")

        assertEquals(401, response.statusCode())
    }

    @Test
    fun `unknown station is forbidden`() {
        val response = post(TelemetryJson.toJson(event(stationId = "ST-999999")))

        assertEquals(403, response.statusCode())
    }

    @Test
    fun `suspended station is forbidden`() {
        jdbcTemplate.update("UPDATE stations SET status = 'SUSPENDED' WHERE station_id = 'ST-000012'")

        val response = post(TelemetryJson.toJson(event(stationId = "ST-000012")))

        assertEquals(403, response.statusCode())
    }

    @Test
    fun `invalid event returns 400 and goes to dlq`() {
        val body =
            """
            {
              "station_id": "ST-000002",
              "connector_id": "CCS-01",
              "event_ts": "2026-12-03T10:15:30Z",
              "schema_version": 1
            }
            """.trimIndent()

        val response = post(body)

        assertEquals(400, response.statusCode())
        val record = consumeUntil("telemetry.dlq", "ST-000002")
        assertNotNull(record)
        val envelope = TelemetryJson.mapper.readTree(record.value())
        assertEquals("schema", envelope.path("reason").asString())
    }

    @Test
    fun `rate limit returns 429 with Retry-After`() {
        val stationId = "ST-000004"
        assertEquals(202, post(TelemetryJson.toJson(event(stationId))).statusCode())
        assertEquals(202, post(TelemetryJson.toJson(event(stationId))).statusCode())

        val response = post(TelemetryJson.toJson(event(stationId)))

        assertEquals(429, response.statusCode())
        assertNotNull(response.headers().firstValue("Retry-After").orElse(null))
    }

    @Test
    fun `unsupported media type returns 415`() {
        val response = post(TelemetryJson.toJson(event(stationId = "ST-000020")), contentType = "text/plain")

        assertEquals(415, response.statusCode())
    }

    @Test
    fun `oversized body returns 413`() {
        val body = """{"x":"""" + "a".repeat(70_000) + "\"}"

        val response = post(body)

        assertEquals(413, response.statusCode())
    }

    @Test
    fun `oversized chunked body returns 413`() {
        val body = "a".repeat(70_000).toByteArray()
        val request =
            HttpRequest
                .newBuilder(URI.create("http://localhost:$port/v1/telemetry"))
                .header("Content-Type", "application/json")
                .header("X-API-Key", "dev-station-key")
                .POST(HttpRequest.BodyPublishers.ofInputStream { body.inputStream() })
                .build()

        val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())

        assertEquals(413, response.statusCode())
    }

    @Test
    fun `unsupported schema version is rejected`() {
        val body =
            TelemetryJson
                .toJson(event(stationId = "ST-000021"))
                .replace("\"schema_version\":1", "\"schema_version\":2")

        val response = post(body)

        assertEquals(400, response.statusCode())
    }

    private fun post(
        body: String,
        apiKey: String? = "dev-station-key",
        contentType: String = "application/json",
    ): HttpResponse<String> {
        val builder =
            HttpRequest
                .newBuilder(URI.create("http://localhost:$port/v1/telemetry"))
                .header("Content-Type", contentType)
                .POST(HttpRequest.BodyPublishers.ofString(body))
        if (apiKey != null) {
            builder.header("X-API-Key", apiKey)
        }
        return httpClient.send(builder.build(), HttpResponse.BodyHandlers.ofString())
    }

    private fun consumeUntil(
        topic: String,
        key: String,
        timeout: Duration = Duration.ofSeconds(15),
    ): ConsumerRecord<String, String>? {
        val properties =
            mapOf<String, Any>(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG to kafka.bootstrapServers,
                ConsumerConfig.GROUP_ID_CONFIG to "test-${UUID.randomUUID()}",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG to StringDeserializer::class.java,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG to StringDeserializer::class.java,
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG to "earliest",
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG to false,
            )

        KafkaConsumer<String, String>(properties).use { consumer ->
            consumer.subscribe(listOf(topic))
            val deadline = System.nanoTime() + timeout.toNanos()
            while (System.nanoTime() < deadline) {
                val records = consumer.poll(Duration.ofMillis(200))
                records.firstOrNull { it.key() == key }?.let { return it }
            }
        }
        return null
    }

    private fun event(stationId: String): TelemetryEvent =
        TelemetryEvent(
            eventId = UUID.randomUUID().toString(),
            stationId = stationId,
            connectorId = "CCS-01",
            eventTs = Instant.parse("2026-12-03T10:15:30Z"),
        )

    companion object {
        @Container
        @JvmStatic
        val postgres: PostgreSQLContainer =
            PostgreSQLContainer("postgres:17-alpine")
                .withDatabaseName("charging")
                .withUsername("charging")
                .withPassword("charging")

        @Container
        @JvmStatic
        val kafka: KafkaContainer = KafkaContainer(DockerImageName.parse("apache/kafka:4.4.0"))

        @JvmStatic
        @DynamicPropertySource
        fun properties(registry: DynamicPropertyRegistry) {
            registry.add("spring.datasource.url") { postgres.jdbcUrl }
            registry.add("spring.datasource.username") { postgres.username }
            registry.add("spring.datasource.password") { postgres.password }
            registry.add("spring.kafka.bootstrap-servers") { kafka.bootstrapServers }
        }
    }
}
