package com.charging.telemetry.ingress.kafka

import com.charging.telemetry.contracts.TelemetryJson
import com.charging.telemetry.ingress.config.IngressProperties
import com.charging.telemetry.ingress.metrics.IngressMetrics
import com.charging.telemetry.ingress.registry.ApiKeyHasher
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
                .send(properties.topics.dlq, key(stationId, rawBody), TelemetryJson.toJson(envelope))
                .thenAccept {
                    metrics.dlqPublished.increment()
                }.exceptionally { error ->
                    metrics.dlqFailed.increment()
                    log.warn("Не удалось отправить невалидное событие в DLQ", error)
                    null
                }
        } catch (e: Exception) {
            metrics.dlqFailed.increment()
            log.warn("Не удалось поставить невалидное событие в DLQ", e)
        }
    }

    /**
     * Ключ раздела DLQ. Без станции (битый JSON) берём хэш тела: иначе все
     * такие записи уходили бы в одну партицию и создавали хотспот.
     */
    private fun key(
        stationId: String?,
        rawBody: String,
    ): String = stationId ?: ApiKeyHasher.hash(rawBody).take(16)

    private fun parsePayload(rawBody: String): Any =
        runCatching { TelemetryJson.mapper.readTree(rawBody) }
            .getOrElse { rawBody }
}
