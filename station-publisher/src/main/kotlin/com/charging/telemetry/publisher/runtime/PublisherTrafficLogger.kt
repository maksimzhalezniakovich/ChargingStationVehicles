package com.charging.telemetry.publisher.runtime

import com.charging.telemetry.publisher.config.PublisherProperties
import com.charging.telemetry.publisher.delivery.Outbox
import com.charging.telemetry.publisher.delivery.PublisherMetrics
import org.slf4j.LoggerFactory
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.stereotype.Component
import java.util.Locale

/**
 * Раз в 5 секунд пишет в лог фактический поток publisher'а.
 *
 * Это дешёвая альтернатива логированию каждого события: при 1500 rps
 * построчный лог быстро превратился бы в мусор.
 */
@Component
class PublisherTrafficLogger(
    private val metrics: PublisherMetrics,
    private val outbox: Outbox,
    private val properties: PublisherProperties,
) {
    private val log = LoggerFactory.getLogger(javaClass)

    private var lastGenerated = 0.0
    private var lastSent = 0.0
    private var lastRetried = 0.0
    private var lastDlq = 0.0
    private var lastAt = System.nanoTime()

    @Scheduled(fixedRate = 5_000)
    fun logRates() {
        if (!properties.enabled) return

        val now = System.nanoTime()
        val elapsedSeconds = (now - lastAt) / 1_000_000_000.0
        val generated = metrics.generated.count()
        val sent = metrics.sent.count()
        val retried = metrics.retried.count()
        val dlq = metrics.dlq.count()
        val pending = outbox.pending()

        val changed =
            generated != lastGenerated ||
                sent != lastSent ||
                retried != lastRetried ||
                dlq != lastDlq ||
                pending > 0

        if (changed && elapsedSeconds > 0) {
            log.info(
                "publisher: generated={}/s sent={}/s retried={}/s dlq={}/s buffer.pending={}",
                rate(generated - lastGenerated, elapsedSeconds),
                rate(sent - lastSent, elapsedSeconds),
                rate(retried - lastRetried, elapsedSeconds),
                rate(dlq - lastDlq, elapsedSeconds),
                pending,
            )
        }

        lastGenerated = generated
        lastSent = sent
        lastRetried = retried
        lastDlq = dlq
        lastAt = now
    }

    private fun rate(
        delta: Double,
        seconds: Double,
    ): String = String.format(Locale.ROOT, "%.1f", delta / seconds)
}
