package com.charging.telemetry.ingress.observability

import com.charging.telemetry.ingress.metrics.IngressMetrics
import org.slf4j.LoggerFactory
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.stereotype.Component
import java.util.Locale

/**
 * Раз в 5 секунд пишет в лог фактический поток ingress'а.
 *
 * Логировать каждый запрос при 1500 rps нельзя: это зашумит лог и добавит
 * нагрузку. Здесь видны принятые/отклонённые события и отказы Kafka.
 */
@Component
class IngressTrafficLogger(
    private val metrics: IngressMetrics,
) {
    private val log = LoggerFactory.getLogger(javaClass)

    private var lastAccepted = 0.0
    private var lastRejected = 0.0
    private var lastRateLimited = 0.0
    private var lastKafkaFailed = 0.0
    private var lastDlqPublished = 0.0
    private var lastAt = System.nanoTime()

    @Scheduled(fixedRate = 5_000)
    fun logRates() {
        val now = System.nanoTime()
        val elapsedSeconds = (now - lastAt) / 1_000_000_000.0
        val accepted = metrics.accepted.count()
        val rejected = metrics.rejected.count()
        val rateLimited = metrics.rateLimited.count()
        val kafkaFailed = metrics.kafkaFailed.count()
        val dlqPublished = metrics.dlqPublished.count()

        val changed =
            accepted != lastAccepted ||
                rejected != lastRejected ||
                rateLimited != lastRateLimited ||
                kafkaFailed != lastKafkaFailed ||
                dlqPublished != lastDlqPublished

        if (changed && elapsedSeconds > 0) {
            log.info(
                "ingress: accepted={}/s (total={}) rejected={}/s rate_limited={}/s " +
                    "kafka_failed={}/s dlq={}/s",
                rate(accepted - lastAccepted, elapsedSeconds),
                accepted.toLong(),
                rate(rejected - lastRejected, elapsedSeconds),
                rate(rateLimited - lastRateLimited, elapsedSeconds),
                rate(kafkaFailed - lastKafkaFailed, elapsedSeconds),
                rate(dlqPublished - lastDlqPublished, elapsedSeconds),
            )
        }

        lastAccepted = accepted
        lastRejected = rejected
        lastRateLimited = rateLimited
        lastKafkaFailed = kafkaFailed
        lastDlqPublished = dlqPublished
        lastAt = now
    }

    private fun rate(
        delta: Double,
        seconds: Double,
    ): String = String.format(Locale.ROOT, "%.1f", delta / seconds)
}
