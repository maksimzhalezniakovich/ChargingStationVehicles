package com.charging.telemetry.publisher.runtime

import com.charging.telemetry.publisher.config.PublisherProperties
import com.charging.telemetry.publisher.delivery.Outbox
import com.charging.telemetry.publisher.delivery.PublisherMetrics
import com.charging.telemetry.publisher.simulation.FleetSimulator
import org.slf4j.LoggerFactory
import org.springframework.stereotype.Component
import java.util.concurrent.locks.LockSupport

@Component
class FleetGenerator(
    private val simulator: FleetSimulator,
    private val outbox: Outbox,
    private val properties: PublisherProperties,
    private val metrics: PublisherMetrics,
) {
    private val log = LoggerFactory.getLogger(javaClass)
    private var thread: Thread? = null

    @Volatile
    private var running = false

    fun start() {
        if (running) return
        running = true
        thread =
            Thread
                .ofPlatform()
                .name("fleet-generator")
                .daemon(true)
                .start(::loop)
        log.info(
            "Генератор запущен: {} станций × {} коннекторов, target={} rps, профиль={}",
            properties.stationCount,
            properties.connectorsPerStation,
            properties.targetRate,
            properties.profile,
        )
    }

    fun stop() {
        running = false
        thread?.interrupt()
        thread?.join(STOP_TIMEOUT_MILLIS)
        thread = null
    }

    private fun loop() {
        val tickMillis = properties.tickInterval.toMillis().coerceAtLeast(1)
        val eventsPerTick = properties.targetRate * tickMillis / 1000.0
        val eventIntervalSeconds =
            properties.stationCount.toDouble() * properties.connectorsPerStation / properties.targetRate
        var carry = 0.0
        var nextTickAt = System.nanoTime()

        while (running) {
            val total = eventsPerTick + carry
            val count = total.toInt()
            carry = total - count

            repeat(count) {
                if (!running) return
                val event = simulator.nextEvent(eventIntervalSeconds)
                if (!outbox.offer(event)) return
                metrics.generated.increment()
            }

            nextTickAt += tickMillis * 1_000_000L
            val sleepNanos = nextTickAt - System.nanoTime()
            if (sleepNanos > 0) {
                LockSupport.parkNanos(sleepNanos)
            } else {
                nextTickAt = System.nanoTime()
            }
        }
    }

    private companion object {
        private const val STOP_TIMEOUT_MILLIS = 5_000L
    }
}
