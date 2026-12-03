package com.charging.telemetry.ingress.kafka

import com.charging.telemetry.contracts.model.TelemetryEvent
import com.charging.telemetry.ingress.config.IngressProperties
import com.charging.telemetry.ingress.metrics.IngressMetrics
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.mockito.Mockito
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.core.ProducerFactory
import org.springframework.kafka.support.SendResult
import java.time.Duration
import java.time.Instant
import java.util.UUID
import java.util.concurrent.CompletableFuture
import kotlin.test.Test
import kotlin.test.assertTrue

class TelemetryPublisherTest {
    @Test
    fun `returns unavailable when kafka send fails`() {
        @Suppress("UNCHECKED_CAST")
        val producerFactory = Mockito.mock(ProducerFactory::class.java) as ProducerFactory<String, String>
        val template =
            object : KafkaTemplate<String, String>(producerFactory) {
                override fun send(
                    topic: String,
                    key: String,
                    data: String?,
                ): CompletableFuture<SendResult<String, String>> =
                    CompletableFuture.failedFuture(RuntimeException("kafka is down"))
            }

        val publisher =
            TelemetryPublisher(
                template,
                IngressProperties(kafkaAckTimeout = Duration.ofMillis(100)),
                IngressMetrics(SimpleMeterRegistry()),
            )

        val result =
            publisher.publish(
                TelemetryEvent(
                    eventId = UUID.randomUUID().toString(),
                    stationId = "ST-000001",
                    connectorId = "CCS-01",
                    eventTs = Instant.parse("2026-12-03T10:15:30Z"),
                ),
            )

        assertTrue(result is PublishResult.Unavailable)
    }
}
