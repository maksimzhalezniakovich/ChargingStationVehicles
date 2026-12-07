package com.charging.telemetry.streams.topology

import com.charging.telemetry.contracts.TelemetryJson
import com.charging.telemetry.contracts.model.AggregateRecord
import com.charging.telemetry.contracts.model.TelemetryEvent
import com.charging.telemetry.streams.config.StreamsProperties
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.apache.kafka.clients.admin.AdminClient
import org.apache.kafka.clients.admin.AdminClientConfig
import org.apache.kafka.clients.admin.NewTopic
import org.apache.kafka.clients.admin.OffsetSpec
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.serialization.Serdes
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.kafka.common.serialization.StringSerializer
import org.apache.kafka.streams.KafkaStreams
import org.apache.kafka.streams.StreamsBuilder
import org.apache.kafka.streams.StreamsConfig
import org.awaitility.Awaitility.await
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import org.testcontainers.kafka.KafkaContainer
import org.testcontainers.utility.DockerImageName
import java.nio.file.Path
import java.time.Duration
import java.time.Instant
import java.util.Properties
import java.util.UUID
import java.util.concurrent.TimeUnit
import kotlin.test.assertEquals
import kotlin.test.assertTrue

@Testcontainers
class StreamsRestartIntegrationTest {
    @TempDir
    lateinit var stateDir: Path

    private val suffix = UUID.randomUUID().toString().take(8)
    private val rawTopic = "raw-$suffix"
    private val hourlyTopic = "hourly-$suffix"
    private val dailyTopic = "daily-$suffix"
    private val applicationId = "streams-restart-$suffix"

    private val properties =
        StreamsProperties(
            rawTopic = rawTopic,
            hourlyTopic = hourlyTopic,
            dailyTopic = dailyTopic,
            dedupeRetention = Duration.ofHours(24),
            dedupeWindow = Duration.ofMinutes(1),
            windowSize = Duration.ofMinutes(1),
            grace = Duration.ofSeconds(10),
            dailyGrace = Duration.ofMinutes(2),
        )

    @Test
    fun `dedupe state is restored from changelog after restart`() {
        createTopics()
        val firstEvent = event(id = "event-1", ts = BASE.plusSeconds(10))
        val secondEvent = event(id = "event-2", ts = BASE.plusSeconds(20))

        val first = startStreams()
        try {
            produce(firstEvent)
            awaitProcessed(first)
        } finally {
            first.close(Duration.ofSeconds(30))
        }

        assertTrue(stateDir.toFile().deleteRecursively(), "state dir should be removable")

        val second = startStreams()
        try {
            produce(firstEvent)
            produce(secondEvent)
            produce(event(id = "tick", stationId = "ST-TICK", ts = BASE.plusSeconds(120)))

            val aggregate = awaitHourlyAggregate()
            assertEquals(2, aggregate.eventCount)
        } finally {
            second.close(Duration.ofSeconds(30))
        }
    }

    private fun startStreams(): KafkaStreams {
        val config =
            Properties().apply {
                put(StreamsConfig.APPLICATION_ID_CONFIG, applicationId)
                put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.bootstrapServers)
                put(StreamsConfig.STATE_DIR_CONFIG, stateDir.toString())
                put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 1)
                put(StreamsConfig.REPLICATION_FACTOR_CONFIG, 1)
                put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 100)
                put(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, 0)
                put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde::class.java.name)
                put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde::class.java.name)
            }
        val topology = TelemetryTopology(properties, SimpleMeterRegistry()).build(StreamsBuilder())
        val streams = KafkaStreams(topology, config)
        streams.start()
        await().atMost(Duration.ofSeconds(60)).until { streams.state() == KafkaStreams.State.RUNNING }
        return streams
    }

    private fun createTopics() {
        admin().use { admin ->
            admin
                .createTopics(
                    listOf(
                        NewTopic(rawTopic, 1, 1),
                        NewTopic(hourlyTopic, 1, 1),
                        NewTopic(dailyTopic, 1, 1),
                    ),
                ).all()
                .get(30, TimeUnit.SECONDS)
        }
    }

    private fun produce(event: TelemetryEvent) {
        val config =
            mapOf<String, Any>(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG to kafka.bootstrapServers,
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG to StringSerializer::class.java,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG to StringSerializer::class.java,
            )
        KafkaProducer<String, String>(config).use { producer ->
            producer.send(ProducerRecord(rawTopic, event.stationId, TelemetryJson.toJson(event))).get()
        }
    }

    private fun awaitProcessed(streams: KafkaStreams) {
        await().atMost(Duration.ofSeconds(60)).untilAsserted {
            assertEquals(KafkaStreams.State.RUNNING, streams.state())
            admin().use { admin ->
                val committed = admin.listConsumerGroupOffsets(applicationId).partitionsToOffsetAndMetadata().get()
                assertTrue(committed.isNotEmpty(), "group offsets should be committed")
                val endOffsets = admin.listOffsets(committed.keys.associateWith { OffsetSpec.latest() }).all().get()
                val lag =
                    committed.entries.sumOf { (partition, offset) ->
                        endOffsets.getValue(partition).offset() -
                            offset.offset()
                    }
                assertEquals(0L, lag)
            }
        }
    }

    private fun awaitHourlyAggregate(): AggregateRecord {
        val consumerConfig =
            mapOf<String, Any>(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG to kafka.bootstrapServers,
                ConsumerConfig.GROUP_ID_CONFIG to "assert-$suffix-${UUID.randomUUID()}",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG to StringDeserializer::class.java,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG to StringDeserializer::class.java,
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG to "earliest",
            )
        KafkaConsumer<String, String>(consumerConfig).use { consumer ->
            consumer.subscribe(listOf(hourlyTopic))
            val deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos()
            while (System.nanoTime() < deadline) {
                consumer.poll(Duration.ofMillis(500)).forEach { record ->
                    val aggregate = TelemetryJson.mapper.readValue(record.value(), AggregateRecord::class.java)
                    if (aggregate.stationId == STATION_ID) return aggregate
                }
            }
        }
        error("hourly aggregate was not produced")
    }

    private fun admin(): AdminClient =
        AdminClient.create(
            mapOf(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG to kafka.bootstrapServers,
                AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG to 5_000,
            ),
        )

    private fun event(
        id: String,
        stationId: String = STATION_ID,
        ts: Instant,
    ): TelemetryEvent =
        TelemetryEvent(
            eventId = id,
            stationId = stationId,
            connectorId = "CCS-01",
            eventTs = ts,
        )

    companion object {
        private const val STATION_ID = "ST-1"
        private val BASE: Instant = Instant.parse("2026-01-01T00:00:00Z")

        @Container
        @JvmStatic
        val kafka: KafkaContainer = KafkaContainer(DockerImageName.parse("apache/kafka:4.4.0"))
    }
}
