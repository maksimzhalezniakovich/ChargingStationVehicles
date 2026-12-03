package com.charging.telemetry.ingress.kafka

import com.charging.telemetry.contracts.TelemetryJson
import com.charging.telemetry.ingress.config.IngressProperties
import com.charging.telemetry.ingress.metrics.IngressMetrics
import org.slf4j.LoggerFactory
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.stereotype.Component
import java.time.Clock

@Component
class DlqPublisher(
    private val kafkaTemplate: KafkaTemplate<String, String>,
    private val properties: IngressProperties,
    private val metrics: IngressMetrics,
    private val clock: Clock,
) {
    private val log = LoggerFactory.getLogger(javaClass)

    fun publish(
        rawBody: String,
        stationId: String?,
        reason: String,
        errors: List<String>,
    ) {
        val envelope =
            linkedMapOf<String, Any>(
                "failed_at" to clock.instant().toString(),
                "reason" to reason,
                "errors" to errors,
                "station_id" to (stationId ?: ""),
                "payload" to parsePayload(rawBody),
            )

        try {
            kafkaTemplate
                .send(properties.topics.dlq, stationId ?: "unknown", TelemetryJson.toJson(envelope))
                .whenComplete { _, error ->
                    if (error != null) {
                        metrics.dlqFailed.increment()
                        log.warn("Не удалось отправить невалидное событие в DLQ", error)
                    } else {
                        metrics.dlqPublished.increment()
                    }
                }
        } catch (e: Exception) {
            metrics.dlqFailed.increment()
            log.warn("Не удалось поставить невалидное событие в DLQ", e)
        }
    }

    private fun parsePayload(rawBody: String): Any =
        runCatching { TelemetryJson.mapper.readTree(rawBody) }
            .getOrElse { rawBody }
}
