package com.charging.telemetry.ingress.metrics

import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import org.springframework.stereotype.Component

@Component
class IngressMetrics(
    registry: MeterRegistry,
) {
    val accepted: Counter = registry.counter("ingress.events.accepted")
    val rejected: Counter = registry.counter("ingress.events.rejected")
    val rateLimited: Counter = registry.counter("ingress.requests.rate_limited")
    val kafkaSent: Counter = registry.counter("ingress.kafka.sent")
    val kafkaFailed: Counter = registry.counter("ingress.kafka.failed")
    val dlqPublished: Counter = registry.counter("ingress.dlq.published")
    val dlqFailed: Counter = registry.counter("ingress.dlq.failed")

    val kafkaTimer: Timer =
        Timer
            .builder("ingress.kafka.send.duration")
            .publishPercentiles(0.5, 0.95, 0.99)
            .register(registry)
}
