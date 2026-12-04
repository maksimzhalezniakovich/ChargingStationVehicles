package com.charging.telemetry.ingress.config

import org.apache.kafka.clients.admin.NewTopic
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.kafka.config.TopicBuilder
import java.time.Clock

@Configuration
class IngressConfiguration {
    @Bean
    fun clock(): Clock = Clock.systemUTC()

    @Bean
    fun telemetryRawTopic(properties: IngressProperties): NewTopic =
        TopicBuilder
            .name(properties.topics.raw)
            .partitions(properties.topics.rawPartitions)
            .replicas(properties.topics.replicationFactor)
            .config(
                "retention.ms",
                properties.topics.rawRetention
                    .toMillis()
                    .toString(),
            ).config("min.insync.replicas", properties.topics.minInSyncReplicas.toString())
            .config("compression.type", properties.topics.compressionType)
            .config("cleanup.policy", "delete")
            .build()

    @Bean
    fun telemetryDlqTopic(properties: IngressProperties): NewTopic =
        TopicBuilder
            .name(properties.topics.dlq)
            .partitions(properties.topics.dlqPartitions)
            .replicas(properties.topics.replicationFactor)
            .config(
                "retention.ms",
                properties.topics.dlqRetention
                    .toMillis()
                    .toString(),
            ).config("min.insync.replicas", properties.topics.minInSyncReplicas.toString())
            .config("compression.type", properties.topics.compressionType)
            .config("cleanup.policy", "delete")
            .build()
}
