package com.charging.telemetry.publisher.delivery

import com.charging.telemetry.contracts.TelemetryJson
import com.charging.telemetry.contracts.model.TelemetryEvent
import com.charging.telemetry.publisher.config.PublisherProperties
import org.slf4j.LoggerFactory
import org.springframework.stereotype.Component
import java.io.IOException
import java.nio.file.Files
import java.nio.file.StandardOpenOption
import java.time.Instant

@Component
class DlqWriter(
    private val properties: PublisherProperties,
    private val metrics: PublisherMetrics,
) {
    private val log = LoggerFactory.getLogger(javaClass)
    private val lock = Any()

    init {
        properties.dlqPath.parent?.let { Files.createDirectories(it) }
    }

    fun write(
        event: TelemetryEvent,
        result: SendResult.Permanent,
        attempt: Int,
    ) {
        val record =
            linkedMapOf<String, Any>(
                "failed_at" to Instant.now().toString(),
                "status" to result.status,
                "attempt" to attempt,
                "response" to result.body.take(MAX_RESPONSE_CHARS),
                "event" to event,
            )
        val line = TelemetryJson.toJson(record) + "\n"

        try {
            synchronized(lock) {
                Files.writeString(
                    properties.dlqPath,
                    line,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.APPEND,
                    StandardOpenOption.WRITE,
                )
            }
        } catch (e: IOException) {
            metrics.dlqWriteFailed.increment()
            log.error("Не удалось записать событие {} в DLQ {}", event.eventId, properties.dlqPath, e)
        }
    }

    private companion object {
        private const val MAX_RESPONSE_CHARS = 1024
    }
}
