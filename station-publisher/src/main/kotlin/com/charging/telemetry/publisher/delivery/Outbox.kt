package com.charging.telemetry.publisher.delivery

import com.charging.telemetry.contracts.model.TelemetryEvent
import io.micrometer.core.instrument.MeterRegistry
import java.time.Duration
import java.util.concurrent.ArrayBlockingQueue
import java.util.concurrent.DelayQueue
import java.util.concurrent.Semaphore
import java.util.concurrent.TimeUnit

/**
 * Ограниченный in-memory outbox.
 *
 * Свежие события лежат в [fresh], повторы — в [retries]. Семафор [slots]
 * ограничивает суммарное число событий в обоих очередях и даёт backpressure
 * генератору: при заполнении буфера он блокируется, а не теряет события.
 */
class Outbox(
    private val capacity: Int,
    registry: MeterRegistry,
) {
    private val fresh = ArrayBlockingQueue<TelemetryEvent>(capacity)
    private val retries = DelayQueue<RetryItem>()
    private val slots = Semaphore(capacity)

    init {
        registry.gauge("publisher.buffer.pending", this) { it.pending().toDouble() }
    }

    fun offer(event: TelemetryEvent): Boolean {
        try {
            slots.acquire()
        } catch (_: InterruptedException) {
            Thread.currentThread().interrupt()
            return false
        }

        return try {
            fresh.put(event)
            true
        } catch (_: InterruptedException) {
            slots.release()
            Thread.currentThread().interrupt()
            false
        }
    }

    fun pollFresh(timeout: Duration): TelemetryEvent? =
        try {
            fresh.poll(timeout.toMillis().coerceAtLeast(1), TimeUnit.MILLISECONDS)
        } catch (_: InterruptedException) {
            Thread.currentThread().interrupt()
            null
        }

    fun pollRetry(): RetryItem? = retries.poll()

    fun scheduleRetry(
        event: TelemetryEvent,
        attempt: Int,
        delay: Duration,
    ) {
        retries.put(RetryItem(event, attempt, delay))
    }

    fun complete() {
        slots.release()
    }

    fun pending(): Int = capacity - slots.availablePermits()

    fun freshSize(): Int = fresh.size

    fun retrySize(): Int = retries.size
}
