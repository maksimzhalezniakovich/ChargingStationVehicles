package com.charging.telemetry.publisher.runtime

import com.charging.telemetry.publisher.config.PublisherProperties
import com.charging.telemetry.publisher.delivery.Outbox
import com.charging.telemetry.publisher.delivery.SenderPool
import org.slf4j.LoggerFactory
import org.springframework.context.SmartLifecycle
import org.springframework.stereotype.Component
import java.util.concurrent.atomic.AtomicBoolean

@Component
class PublisherRuntime(
    private val properties: PublisherProperties,
    private val generator: FleetGenerator,
    private val senderPool: SenderPool,
    private val outbox: Outbox,
) : SmartLifecycle {
    private val log = LoggerFactory.getLogger(javaClass)
    private val running = AtomicBoolean(false)

    override fun start() {
        if (!running.compareAndSet(false, true)) return
        if (!properties.enabled) {
            log.info("Publisher отключён через publisher.enabled=false")
            return
        }
        senderPool.start()
        generator.start()
    }

    override fun stop() {
        if (!running.compareAndSet(true, false)) return
        if (!properties.enabled) return

        generator.stop()
        val deadline = System.nanoTime() + properties.shutdownDrainTimeout.toNanos()
        while (outbox.pending() > 0 && System.nanoTime() < deadline) {
            try {
                Thread.sleep(DRAIN_POLL_MILLIS)
            } catch (_: InterruptedException) {
                Thread.currentThread().interrupt()
                break
            }
        }
        senderPool.stop()

        val left = outbox.pending()
        if (left > 0) {
            log.warn(
                "При остановке не отправлено {} событий; in-memory буфер очищен",
                left,
            )
        }
    }

    override fun isRunning(): Boolean = running.get()

    override fun isAutoStartup(): Boolean = properties.enabled

    private companion object {
        private const val DRAIN_POLL_MILLIS = 100L
    }
}
