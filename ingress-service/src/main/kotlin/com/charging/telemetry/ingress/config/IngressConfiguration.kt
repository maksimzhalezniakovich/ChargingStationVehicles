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
            .build()

    @Bean
    fun telemetryDlqTopic(properties: IngressProperties): NewTopic =
        TopicBuilder
            .name(properties.topics.dlq)
            .partitions(properties.topics.dlqPartitions)
            .replicas(properties.topics.replicationFactor)
            .build()
}
