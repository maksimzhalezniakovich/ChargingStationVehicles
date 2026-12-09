package com.charging.telemetry.streams.topology

import com.charging.telemetry.contracts.TelemetryJson
import com.charging.telemetry.contracts.model.TelemetryEvent
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.streams.processor.TimestampExtractor

/**
 * Event time — это `event_ts` станции, а не время записи в Kafka.
 * Некорректный JSON не должен ломать поток: используем время самой записи.
 */
class TelemetryTimestampExtractor(
    private val maxFutureSkewMs: Long = DEFAULT_MAX_FUTURE_SKEW_MS,
) : TimestampExtractor {
    override fun extract(
        record: ConsumerRecord<Any, Any>,
        partitionTime: Long,
    ): Long {
        val json = record.value() as? String ?: return fallbackTimestamp(record, partitionTime)
        return runCatching {
            val eventTs = TelemetryJson.fromJson<TelemetryEvent>(json).eventTs.toEpochMilli()
            val maxAllowed = System.currentTimeMillis() + maxFutureSkewMs
            eventTs.coerceAtLeast(0).coerceAtMost(maxAllowed)
        }.getOrElse { fallbackTimestamp(record, partitionTime) }
    }

    /**
     * `partitionTime` равен -1, пока в партиции не было ни одного события.
     * Возвращать его в этом случае нельзя: Kafka Streams отбросит запись.
     */
    private fun fallbackTimestamp(
        record: ConsumerRecord<Any, Any>,
        partitionTime: Long,
    ): Long =
        record
            .timestamp()
            .takeIf { it >= 0 }
            ?: partitionTime.takeIf { it >= 0 }
            ?: System.currentTimeMillis()

    private companion object {
        private const val DEFAULT_MAX_FUTURE_SKEW_MS = 5 * 60 * 1000L
    }
}
