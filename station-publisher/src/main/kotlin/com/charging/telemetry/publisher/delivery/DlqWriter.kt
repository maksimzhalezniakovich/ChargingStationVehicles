package com.charging.telemetry.publisher.delivery

import com.charging.telemetry.contracts.TelemetryJson
import com.charging.telemetry.contracts.model.TelemetryEvent
import com.charging.telemetry.publisher.config.PublisherProperties
import org.slf4j.LoggerFactory
import org.springframework.stereotype.Component
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.StandardOpenOption
import java.time.Instant
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong

@Component
class DlqWriter(
    private val properties: PublisherProperties,
    private val metrics: PublisherMetrics,
) {
    private val log = LoggerFactory.getLogger(javaClass)
    private val lock = Any()
    private val bytesWritten =
        AtomicLong(
            if (Files.exists(properties.dlqPath)) Files.size(properties.dlqPath) else 0L,
        )
    private val limitLogged = AtomicBoolean(false)

    init {
        properties.dlqPath.parent?.let { Files.createDirectories(it) }
        require(properties.dlqMaxBytes > 0) { "publisher.dlq-max-bytes должен быть положительным" }
    }

    fun write(
        event: TelemetryEvent,
        result: SendResult.Permanent,
        attempt: Int,
    ) {
        try {
            val record =
                linkedMapOf<String, Any>(
                    "failed_at" to Instant.now().toString(),
                    "status" to result.status,
                    "attempt" to attempt,
                    "response" to result.body.take(MAX_RESPONSE_CHARS),
                    "event" to event,
                )
            val line = TelemetryJson.toJson(record) + "\n"
            val lineBytes = line.toByteArray(StandardCharsets.UTF_8).size
            if (bytesWritten.get() + lineBytes > properties.dlqMaxBytes) {
                metrics.dlqDropped.increment()
                if (limitLogged.compareAndSet(false, true)) {
                    log.error(
                        "DLQ {} достиг лимита {} байт; новые события не записываются",
                        properties.dlqPath,
                        properties.dlqMaxBytes,
                    )
                }
                return
            }

            synchronized(lock) {
                Files.writeString(
                    properties.dlqPath,
                    line,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.APPEND,
                    StandardOpenOption.WRITE,
                )
                bytesWritten.addAndGet(lineBytes.toLong())
            }
        } catch (e: Exception) {
            metrics.dlqWriteFailed.increment()
            log.error("Не удалось записать событие {} в DLQ {}", event.eventId, properties.dlqPath, e)
        }
    }

    private companion object {
        private const val MAX_RESPONSE_CHARS = 1024
    }
}
