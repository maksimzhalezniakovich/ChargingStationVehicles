package com.charging.telemetry.streams.config

import com.charging.telemetry.streams.topology.TelemetryTopology
import io.micrometer.core.instrument.MeterRegistry
import org.apache.kafka.clients.admin.NewTopic
import org.apache.kafka.streams.StreamsBuilder
import org.apache.kafka.streams.Topology
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.kafka.annotation.EnableKafkaStreams
import org.springframework.kafka.config.TopicBuilder.name
import org.springframework.kafka.core.KafkaAdmin.NewTopics
import java.time.Duration

/**
 * Включает Kafka Streams и регистрирует топики агрегатов.
 *
 * `defaultKafkaStreamsConfig` создаётся Spring Boot из `spring.kafka.streams.*`,
 * поэтому здесь достаточно бина [Topology].
 */
@Configuration
@EnableKafkaStreams
@EnableConfigurationProperties(StreamsProperties::class)
class StreamsConfiguration(
    private val properties: StreamsProperties,
    private val meterRegistry: MeterRegistry,
) {
    @Bean
    fun telemetryTopology(builder: StreamsBuilder): Topology =
        TelemetryTopology(properties, meterRegistry).build(builder)

    @Bean
    fun aggregateTopics(): NewTopics =
        NewTopics(
            aggregateTopic(properties.hourlyTopic, properties.hourlyRetention),
            aggregateTopic(properties.dailyTopic, properties.dailyRetention),
        )

    private fun aggregateTopic(
        topic: String,
        retention: Duration,
    ): NewTopic =
        name(topic)
            .partitions(properties.aggregatePartitions)
            .replicas(properties.replicationFactor)
            .config("retention.ms", retention.toMillis().toString())
            .config("min.insync.replicas", properties.minInSyncReplicas.toString())
            .config("compression.type", properties.compressionType)
            .config("cleanup.policy", "delete")
            .build()
}
