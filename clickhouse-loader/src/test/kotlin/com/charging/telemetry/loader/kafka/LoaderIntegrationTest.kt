package com.charging.telemetry.loader.kafka

import com.charging.telemetry.contracts.TelemetryJson
import com.charging.telemetry.contracts.model.AggregateRecord
import com.charging.telemetry.contracts.model.TelemetryEvent
import com.charging.telemetry.contracts.model.TelemetryMetrics
import com.charging.telemetry.loader.clickhouse.ClickHouseClient
import org.apache.kafka.clients.admin.AdminClient
import org.apache.kafka.clients.admin.AdminClientConfig
import org.apache.kafka.clients.admin.NewTopic
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.serialization.StringSerializer
import org.awaitility.Awaitility.await
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.wait.strategy.Wait
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import org.testcontainers.kafka.KafkaContainer
import org.testcontainers.utility.DockerImageName
import java.time.Duration
import java.time.Instant
import java.util.UUID
import java.util.concurrent.TimeUnit
import kotlin.test.assertTrue

@SpringBootTest(
    properties = [
        "clickhouse.rollups.enabled=false",
        "spring.kafka.consumer.auto-offset-reset=earliest",
    ],
)
@Testcontainers
class LoaderIntegrationTest {
    @Autowired
    private lateinit var client: ClickHouseClient

    @Test
    fun `raw and aggregate records are loaded and audited`() {
        createTopics()

        val windowStart = Instant.now().minusSeconds(3600).truncatedTo(java.time.temporal.ChronoUnit.HOURS)
        val event =
            TelemetryEvent(
                eventId = "load-${UUID.randomUUID()}",
                stationId = "ST-LOAD",
                connectorId = "CCS-01",
                eventTs = windowStart.plusSeconds(10),
                ingestedAt = Instant.now(),
                payloadHash = "a".repeat(64),
                metrics = TelemetryMetrics(voltageV = 100.0, energyKwh = 1.5, sessionId = "s1"),
            )
        produce("telemetry.raw", event.stationId, TelemetryJson.toJson(event))

        val aggregate =
            AggregateRecord(
                stationId = event.stationId,
                connectorId = event.connectorId,
                granularity = "hour",
                windowStart = windowStart,
                windowEnd = windowStart.plusSeconds(3600),
                eventCount = 1,
                voltageSumV = 100.0,
                voltageCount = 1,
                voltageAvgV = 100.0,
                voltageMinV = 100.0,
                voltageMaxV = 100.0,
                temperatureSumC = 0.0,
                temperatureCount = 0,
                temperatureAvgC = null,
                temperatureMaxC = null,
                energyKwhSum = 1.5,
                fastChargeCount = 0,
                sessionCount = 1,
                sessionIds = listOf("s1"),
            )
        produce("telemetry.agg.hourly", "${event.stationId}|${event.connectorId}", TelemetryJson.toJson(aggregate))

        await().atMost(Duration.ofSeconds(60)).untilAsserted {
            assertTrue(count("raw_events") >= 1, "raw_events пуст")
        }
        await().atMost(Duration.ofSeconds(60)).untilAsserted {
            assertTrue(count("agg_hourly") >= 1, "agg_hourly пуст")
        }
        await().atMost(Duration.ofSeconds(60)).untilAsserted {
            assertTrue(count("ingest_audit") >= 2, "ingest_audit пуст")
        }
    }

    private fun count(table: String): Long {
        val suffix = if (table == "ingest_audit") "" else " FINAL"
        return client.query("SELECT count() FROM telemetry.$table$suffix").trim().toLong()
    }

    private fun createTopics() {
        AdminClient.create(mapOf(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG to kafka.bootstrapServers)).use { admin ->
            val existing = admin.listTopics().names().get(30, TimeUnit.SECONDS)
            val missing =
                listOf("telemetry.raw", "telemetry.agg.hourly", "telemetry.agg.daily")
                    .filterNot { it in existing }
                    .map { NewTopic(it, 1, 1) }
            if (missing.isNotEmpty()) {
                try {
                    admin.createTopics(missing).all().get(30, TimeUnit.SECONDS)
                } catch (e: java.util.concurrent.ExecutionException) {
                    if (e.cause !is org.apache.kafka.common.errors.TopicExistsException) throw e
                }
            }
        }
    }

    private fun produce(
        topic: String,
        key: String,
        value: String,
    ) {
        val config =
            mapOf<String, Any>(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG to kafka.bootstrapServers,
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG to StringSerializer::class.java,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG to StringSerializer::class.java,
            )
        KafkaProducer<String, String>(config).use { producer ->
            producer.send(ProducerRecord(topic, key, value)).get(30, TimeUnit.SECONDS)
        }
    }

    companion object {
        @Container
        @JvmStatic
        val kafka: KafkaContainer = KafkaContainer(DockerImageName.parse("apache/kafka:4.4.0"))

        @Container
        @JvmStatic
        val clickhouse: GenericContainer<*> =
            GenericContainer(DockerImageName.parse("clickhouse/clickhouse-server:26.9-alpine"))
                .withExposedPorts(8123)
                .withEnv("CLICKHOUSE_DB", "telemetry")
                .withEnv("CLICKHOUSE_USER", "default")
                .withEnv("CLICKHOUSE_PASSWORD", "charging")
                .waitingFor(Wait.forHttp("/ping").forPort(8123))

        @JvmStatic
        @DynamicPropertySource
        fun properties(registry: DynamicPropertyRegistry) {
            registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers)
            registry.add("clickhouse.url") { "http://${clickhouse.host}:${clickhouse.getMappedPort(8123)}" }
            registry.add("clickhouse.database") { "telemetry" }
            registry.add("clickhouse.password") { "charging" }
        }
    }
}
