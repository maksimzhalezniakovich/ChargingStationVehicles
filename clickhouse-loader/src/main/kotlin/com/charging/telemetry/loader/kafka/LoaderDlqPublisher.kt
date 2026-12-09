package com.charging.telemetry.loader.kafka

import com.charging.telemetry.contracts.TelemetryJson
import com.charging.telemetry.loader.config.ClickHouseProperties
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.stereotype.Component
import java.time.Instant
import java.util.concurrent.TimeUnit

/**
 * Отправляет неразобранные записи в общий DLQ вместо тихого пропуска.
 *
 * Если DLQ недоступен, исключение пробрасывается: listener не подтвердит offset,
 * и батч будет повторён — лучше задержка, чем потеря.
 */
@Component
class LoaderDlqPublisher(
    private val kafkaTemplate: KafkaTemplate<String, String>,
    private val properties: ClickHouseProperties,
) {
    fun publish(
        table: String,
        record: ConsumerRecord<String, String>,
        reason: String,
    ) {
        val envelope =
            linkedMapOf<String, Any>(
                "failed_at" to Instant.now().toString(),
                "reason" to reason,
                "table" to table,
                "topic" to record.topic(),
                "partition" to record.partition(),
                "offset" to record.offset(),
                "payload" to record.value(),
            )
        kafkaTemplate
            .send(properties.loader.dlqTopic, record.key(), TelemetryJson.toJson(envelope))
            .get(DLQ_ACK_TIMEOUT_SECONDS, TimeUnit.SECONDS)
    }

    private companion object {
        const val DLQ_ACK_TIMEOUT_SECONDS = 5L
    }
}
