package com.charging.telemetry.ingress.observability

import com.charging.telemetry.ingress.config.IngressProperties
import io.micrometer.core.instrument.Gauge
import io.micrometer.core.instrument.MeterRegistry
import org.apache.kafka.clients.admin.AdminClient
import org.apache.kafka.clients.admin.AdminClientConfig
import org.apache.kafka.clients.admin.OffsetSpec
import org.apache.kafka.clients.admin.TopicDescription
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.config.ConfigResource
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.context.SmartLifecycle
import org.springframework.stereotype.Component
import java.time.Duration
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.Executors
import java.util.concurrent.ScheduledExecutorService
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong

/**
 * Периодически описывает топики Kafka и публикует метрики:
 * партиции, replication factor, under-replicated/offline partitions,
 * суммарный log-end offset и лаг consumer group Streams.
 */
@Component
class KafkaTopicMonitor(
    @Value("\${spring.kafka.bootstrap-servers}")
    private val bootstrapServers: String,
    private val properties: IngressProperties,
    private val meterRegistry: MeterRegistry,
) : SmartLifecycle {
    private val log = LoggerFactory.getLogger(javaClass)
    private val running = AtomicBoolean(false)
    private val firstRefresh = AtomicBoolean(true)
    private val errorLogged = AtomicBoolean(false)
    private val lastUnderReplicated = AtomicInteger(-1)
    private val scheduler: ScheduledExecutorService =
        Executors.newSingleThreadScheduledExecutor { runnable ->
            Thread(runnable, "kafka-topic-monitor").apply { isDaemon = true }
        }

    private lateinit var admin: AdminClient

    private val topicStats = ConcurrentHashMap<String, TopicStats>()
    private val consumerLag = AtomicLong(0)

    init {
        listOf(properties.topics.raw, properties.topics.dlq).forEach { topic ->
            val stats = TopicStats()
            topicStats[topic] = stats
            Gauge
                .builder("kafka.topic.partitions", stats) { it.partitions.toDouble() }
                .tag("topic", topic)
                .register(meterRegistry)
            Gauge
                .builder("kafka.topic.replication_factor", stats) { it.replicationFactor.toDouble() }
                .tag("topic", topic)
                .register(meterRegistry)
            Gauge
                .builder("kafka.topic.under_replicated_partitions", stats) { it.underReplicated.toDouble() }
                .tag("topic", topic)
                .register(meterRegistry)
            Gauge
                .builder("kafka.topic.offline_partitions", stats) { it.offline.toDouble() }
                .tag("topic", topic)
                .register(meterRegistry)
            Gauge
                .builder("kafka.topic.log_end_offset", stats) { it.logEndOffset.toDouble() }
                .tag("topic", topic)
                .register(meterRegistry)
            Gauge
                .builder("kafka.topic.min_insync_replicas", stats) { it.minInSyncReplicas.toDouble() }
                .tag("topic", topic)
                .register(meterRegistry)
        }

        Gauge
            .builder("kafka.consumer.lag", consumerLag) { it.get().toDouble() }
            .tag("group", properties.monitoring.consumerGroup)
            .tag("topic", properties.topics.raw)
            .register(meterRegistry)
    }

    override fun start() {
        if (!running.compareAndSet(false, true)) return

        admin =
            AdminClient.create(
                mapOf(
                    AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG to bootstrapServers,
                    AdminClientConfig.CLIENT_ID_CONFIG to "ingress-kafka-topic-monitor",
                    AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG to 5_000,
                    AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG to 5_000,
                ),
            )

        // Первый refresh — в фоновом потоке: недоступный Kafka не должен
        // задерживать старт контекста.
        val intervalMs =
            properties.monitoring.interval
                .toMillis()
                .coerceAtLeast(1_000)
        scheduler.scheduleAtFixedRate({ refresh() }, 0, intervalMs, TimeUnit.MILLISECONDS)
    }

    override fun stop() {
        if (!running.compareAndSet(true, false)) return

        scheduler.shutdownNow()
        if (::admin.isInitialized) {
            admin.close(Duration.ofSeconds(2))
        }
    }

    override fun isRunning(): Boolean = running.get()

    override fun isAutoStartup(): Boolean = true

    fun refresh() {
        try {
            val descriptions =
                admin
                    .describeTopics(topicStats.keys)
                    .allTopicNames()
                    .get(REFRESH_TIMEOUT_SECONDS, TimeUnit.SECONDS)

            descriptions.forEach { (topic, description) -> updateTopic(topic, description) }
            updateConsumerLag()
            errorLogged.set(false)

            val underReplicated = topicStats.values.sumOf { it.underReplicated }
            val previousUnderReplicated = lastUnderReplicated.getAndSet(underReplicated)
            val first = firstRefresh.compareAndSet(true, false)
            if (first || underReplicated != previousUnderReplicated) {
                log.info(
                    "Kafka: raw partitions={}, raw RF={}, dlq partitions={}, under-replicated={}",
                    topicStats[properties.topics.raw]?.partitions,
                    topicStats[properties.topics.raw]?.replicationFactor,
                    topicStats[properties.topics.dlq]?.partitions,
                    underReplicated,
                )
            }

            val rawRf = topicStats[properties.topics.raw]?.replicationFactor ?: 0
            if (rawRf == 1 && first) {
                log.warn(
                    "Kafka RF=1: acks=all не защищает от потери при отказе брокера. " +
                        "Для production задайте INGRESS_TOPIC_REPLICATION_FACTOR=3, " +
                        "INGRESS_MIN_INSYNC_REPLICAS=2 и INGRESS_REQUIRE_HA=true",
                )
            }
        } catch (e: Exception) {
            if (errorLogged.compareAndSet(false, true)) {
                log.warn("Не удалось обновить метрики Kafka", e)
            }
        }
    }

    private fun updateTopic(
        topic: String,
        description: TopicDescription,
    ) {
        val stats = topicStats[topic] ?: return
        val partitions = description.partitions()

        stats.partitions = partitions.size
        stats.replicationFactor = partitions.firstOrNull()?.replicas()?.size ?: 0
        stats.underReplicated = partitions.count { it.isr().size < it.replicas().size }
        stats.offline = partitions.count { it.isr().isEmpty() }

        val offsets =
            admin
                .listOffsets(
                    partitions.associate { partition ->
                        TopicPartition(topic, partition.partition()) to OffsetSpec.latest()
                    },
                ).all()
                .get(REFRESH_TIMEOUT_SECONDS, TimeUnit.SECONDS)
        stats.logEndOffset = offsets.values.sumOf { it.offset() }

        val resource = ConfigResource(ConfigResource.Type.TOPIC, topic)
        stats.minInSyncReplicas =
            admin
                .describeConfigs(listOf(resource))
                .all()
                .get(REFRESH_TIMEOUT_SECONDS, TimeUnit.SECONDS)[resource]
                ?.get("min.insync.replicas")
                ?.value()
                ?.toIntOrNull() ?: 0
    }

    private fun updateConsumerLag() {
        val group = properties.monitoring.consumerGroup
        val topic = properties.topics.raw

        try {
            val committed =
                admin
                    .listConsumerGroupOffsets(group)
                    .partitionsToOffsetAndMetadata()
                    .get(REFRESH_TIMEOUT_SECONDS, TimeUnit.SECONDS)

            val topicPartitions = committed.keys.filter { it.topic() == topic }
            if (topicPartitions.isEmpty()) {
                consumerLag.set(0)
                return
            }

            val endOffsets =
                admin
                    .listOffsets(topicPartitions.associateWith { OffsetSpec.latest() })
                    .all()
                    .get(REFRESH_TIMEOUT_SECONDS, TimeUnit.SECONDS)

            val lag =
                topicPartitions.sumOf { partition ->
                    val current = committed[partition]?.offset() ?: 0L
                    val end = endOffsets[partition]?.offset() ?: 0L
                    (end - current).coerceAtLeast(0L)
                }
            consumerLag.set(lag)
        } catch (_: Exception) {
            // Consumer group появится только после запуска Kafka Streams (задача #5).
            consumerLag.set(0)
        }
    }

    private class TopicStats {
        @Volatile
        var minInSyncReplicas: Int = 0

        @Volatile
        var partitions: Int = 0

        @Volatile
        var replicationFactor: Int = 0

        @Volatile
        var underReplicated: Int = 0

        @Volatile
        var offline: Int = 0

        @Volatile
        var logEndOffset: Long = 0
    }

    private companion object {
        private const val REFRESH_TIMEOUT_SECONDS = 10L
    }
}
