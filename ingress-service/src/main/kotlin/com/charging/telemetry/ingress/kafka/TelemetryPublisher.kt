package com.charging.telemetry.ingress.kafka

import com.charging.telemetry.contracts.TelemetryJson
import com.charging.telemetry.contracts.model.TelemetryEvent
import com.charging.telemetry.ingress.config.IngressProperties
import com.charging.telemetry.ingress.metrics.IngressMetrics
import org.apache.kafka.common.KafkaException
import org.slf4j.LoggerFactory
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.stereotype.Component
import java.util.concurrent.ExecutionException
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicBoolean
import org.springframework.kafka.KafkaException as SpringKafkaException

@Component
class TelemetryPublisher(
    private val kafkaTemplate: KafkaTemplate<String, String>,
    private val properties: IngressProperties,
    private val metrics: IngressMetrics,
) {
    private val log = LoggerFactory.getLogger(javaClass)
    private val unavailableLogged = AtomicBoolean(false)

    fun publish(event: TelemetryEvent): PublishResult {
        val payload = TelemetryJson.toJson(event)
        val startedAt = System.nanoTime()
        return try {
            kafkaTemplate
                .send(properties.topics.raw, event.stationId, payload)
                .get(properties.kafkaAckTimeout.toMillis(), TimeUnit.MILLISECONDS)
            unavailableLogged.set(false)
            metrics.kafkaSent.increment()
            PublishResult.Published
        } catch (e: TimeoutException) {
            unavailable("timeout waiting for Kafka ack", e)
        } catch (e: ExecutionException) {
            unavailable("Kafka send failed: ${e.cause?.message ?: e.message}", e)
        } catch (e: InterruptedException) {
            Thread.currentThread().interrupt()
            unavailable("interrupted while waiting for Kafka ack", e)
        } catch (e: KafkaException) {
            unavailable("Kafka producer error: ${e.message}", e)
        } catch (e: SpringKafkaException) {
            unavailable("Kafka producer error: ${e.message}", e)
        } finally {
            metrics.kafkaTimer.record(System.nanoTime() - startedAt, TimeUnit.NANOSECONDS)
        }
    }

    private fun unavailable(
        reason: String,
        error: Throwable,
    ): PublishResult {
        metrics.kafkaFailed.increment()
        if (unavailableLogged.compareAndSet(false, true)) {
            log.warn("Ingress не может записать событие в Kafka: {}", reason, error)
        }
        return PublishResult.Unavailable(reason)
    }
}

sealed interface PublishResult {
    data object Published : PublishResult

    data class Unavailable(
        val reason: String,
    ) : PublishResult
}
