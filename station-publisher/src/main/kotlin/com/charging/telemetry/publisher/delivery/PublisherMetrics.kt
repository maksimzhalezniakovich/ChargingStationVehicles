package com.charging.telemetry.publisher.delivery

import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import org.springframework.stereotype.Component

@Component
class PublisherMetrics(
    registry: MeterRegistry,
) {
    val generated: Counter = registry.counter("publisher.events.generated")
    val sent: Counter = registry.counter("publisher.events.sent")
    val retried: Counter = registry.counter("publisher.events.retried")
    val dlq: Counter = registry.counter("publisher.events.dlq")
    val dlqWriteFailed: Counter = registry.counter("publisher.events.dlq.write_failed")
    val dlqDropped: Counter = registry.counter("publisher.events.dlq.dropped")

    val sendTimer: Timer =
        Timer
            .builder("publisher.send.duration")
            .publishPercentiles(0.5, 0.95, 0.99)
            .register(registry)
}
