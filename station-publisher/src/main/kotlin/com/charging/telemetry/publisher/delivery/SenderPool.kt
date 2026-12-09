package com.charging.telemetry.publisher.delivery

import com.charging.telemetry.contracts.model.TelemetryEvent
import com.charging.telemetry.publisher.config.PublisherProperties
import org.slf4j.LoggerFactory
import org.springframework.stereotype.Component
import java.time.Duration
import java.util.concurrent.Executors
import java.util.concurrent.ThreadLocalRandom
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean

@Component
class SenderPool(
    private val outbox: Outbox,
    private val sender: TelemetrySender,
    private val dlqWriter: DlqWriter,
    private val properties: PublisherProperties,
    private val metrics: PublisherMetrics,
) {
    private val log = LoggerFactory.getLogger(javaClass)
    private val executor = Executors.newVirtualThreadPerTaskExecutor()
    private val permanentErrorReported = AtomicBoolean(false)

    @Volatile
    private var running = false

    fun start() {
        if (running) return
        running = true
        repeat(properties.senderThreads) {
            executor.submit(::workerLoop)
        }
        log.info(
            "Отправщик запущен: {} виртуальных потоков, ingress={}",
            properties.senderThreads,
            properties.ingressUrl,
        )
    }

    fun stop() {
        if (!running) return
        running = false
        executor.shutdownNow()
        executor.awaitTermination(STOP_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)
        log.info("Отправщик остановлен")
    }

    private fun workerLoop() {
        while (running && !Thread.currentThread().isInterrupted) {
            try {
                val retry = outbox.pollRetry()
                if (retry != null) {
                    process(retry.event, retry.attempt)
                    continue
                }

                val event = outbox.pollFresh(POLL_TIMEOUT) ?: continue
                process(event, 0)
            } catch (e: InterruptedException) {
                Thread.currentThread().interrupt()
                return
            } catch (e: Exception) {
                // Один сбой не должен навсегда убивать воркер и терять permit.
                log.error("Неожиданная ошибка sender-воркера; воркер продолжает работу", e)
                try {
                    Thread.sleep(ERROR_BACKOFF_MILLIS)
                } catch (interrupted: InterruptedException) {
                    Thread.currentThread().interrupt()
                    return
                }
            }
        }
    }

    private fun process(
        event: TelemetryEvent,
        attempt: Int,
    ) {
        try {
            when (val result = sender.send(event)) {
                SendResult.Accepted -> {
                    permanentErrorReported.set(false)
                    metrics.sent.increment()
                    outbox.complete()
                }

                is SendResult.Permanent -> {
                    if (permanentErrorReported.compareAndSet(false, true)) {
                        log.warn(
                            "Ingress отклонил событие {}: HTTP {}; событие записано в DLQ. " +
                                "Дальнейшие постоянные ошибки видны в метрике publisher.events.dlq",
                            event.eventId,
                            result.status,
                        )
                    }
                    dlqWriter.write(event, result, attempt)
                    metrics.dlq.increment()
                    outbox.complete()
                }

                is SendResult.Retryable -> {
                    metrics.retried.increment()
                    outbox.scheduleRetry(event, attempt + 1, result.delay ?: backoff(attempt))
                }
            }
        } catch (e: Exception) {
            log.error("Не удалось обработать событие {}; ставим в retry", event.eventId, e)
            try {
                outbox.scheduleRetry(event, attempt + 1, backoff(attempt))
            } catch (retryError: Exception) {
                log.error("Не удалось поставить событие {} в retry; освобождаем слот", event.eventId, retryError)
                outbox.complete()
            }
        }
    }

    private fun backoff(attempt: Int): Duration {
        val retry = properties.retry
        val base = retry.baseDelay.toMillis().toDouble()
        val max = retry.maxDelay.toMillis().toDouble()
        val exponential = (base * Math.pow(retry.multiplier, attempt.toDouble())).coerceAtMost(max)
        val jitterFactor =
            if (retry.jitter == 0.0) {
                1.0
            } else {
                1.0 + retry.jitter * ThreadLocalRandom.current().nextDouble(-1.0, 1.0)
            }
        return Duration.ofMillis((exponential * jitterFactor).toLong().coerceAtLeast(1))
    }

    private companion object {
        private val POLL_TIMEOUT: Duration = Duration.ofMillis(50)
        private val STOP_TIMEOUT: Duration = Duration.ofSeconds(5)
        private const val ERROR_BACKOFF_MILLIS = 100L
    }
}
