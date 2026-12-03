package com.charging.telemetry.publisher.delivery

import com.charging.telemetry.contracts.model.TelemetryEvent
import java.time.Duration
import java.util.concurrent.Delayed
import java.util.concurrent.TimeUnit

class RetryItem(
    val event: TelemetryEvent,
    val attempt: Int,
    delay: Duration,
) : Delayed {
    private val readyAtNanos: Long = System.nanoTime() + delay.toNanos()

    override fun getDelay(unit: TimeUnit): Long = unit.convert(readyAtNanos - System.nanoTime(), TimeUnit.NANOSECONDS)

    override fun compareTo(other: Delayed): Int =
        getDelay(TimeUnit.NANOSECONDS).compareTo(other.getDelay(TimeUnit.NANOSECONDS))
}
