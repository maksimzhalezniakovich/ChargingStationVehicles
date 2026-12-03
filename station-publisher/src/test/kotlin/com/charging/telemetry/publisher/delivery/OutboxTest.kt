package com.charging.telemetry.publisher.delivery

import com.charging.telemetry.publisher.config.PublisherProperties
import com.charging.telemetry.publisher.support.MockIngressServer
import com.charging.telemetry.publisher.support.MockResponse
import com.charging.telemetry.publisher.support.TestEvents
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.awaitility.Awaitility.await
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.net.http.HttpClient
import java.nio.file.Files
import java.nio.file.Path
import java.time.Clock
import java.time.Duration
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class OutboxTest {
    @TempDir
    lateinit var tempDir: Path

    @Test
    fun `delivers every event exactly once`() {
        MockIngressServer().use { server ->
            Harness(properties(server.url)).use { harness ->
                harness.start()
                val events = (1..500).map { TestEvents.event() }
                events.forEach { assertTrue(harness.outbox.offer(it)) }

                await().atMost(Duration.ofSeconds(10)).untilAsserted {
                    assertEquals(500, server.acceptedIds().size)
                    assertEquals(0, harness.outbox.pending())
                }

                assertEquals(500.0, harness.metrics.sent.count())
                assertTrue(server.requests().all { it.apiKey == "test-key" })
                assertTrue(server.requests().all { it.contentType == "application/json" })
            }
        }
    }

    @Test
    fun `keeps events during outage and delivers after recovery`() {
        MockIngressServer().use { server ->
            val outageUntil = AtomicLong(System.nanoTime() + Duration.ofSeconds(1).toNanos())
            server.respondWith {
                if (System.nanoTime() < outageUntil.get()) {
                    MockResponse(503)
                } else {
                    MockResponse(202)
                }
            }

            Harness(properties(server.url)).use { harness ->
                harness.start()
                val events = (1..200).map { TestEvents.event() }
                events.forEach { assertTrue(harness.outbox.offer(it)) }

                await().atMost(Duration.ofSeconds(15)).untilAsserted {
                    assertEquals(200, server.acceptedIds().size)
                    assertEquals(0, harness.outbox.pending())
                }

                assertTrue(server.requestCount() > 200, "requests=${server.requestCount()}")
                assertTrue(harness.metrics.retried.count() > 0.0)
            }
        }
    }

    @Test
    fun `honours Retry-After on 429`() {
        MockIngressServer().use { server ->
            val firstAttempt = AtomicBoolean(true)
            server.respondWith {
                if (firstAttempt.compareAndSet(true, false)) {
                    MockResponse(429, headers = mapOf("Retry-After" to "1"))
                } else {
                    MockResponse(202)
                }
            }

            val properties =
                properties(
                    ingressUrl = server.url,
                    senderThreads = 1,
                    baseDelay = Duration.ofMillis(10),
                    maxDelay = Duration.ofMillis(10),
                )
            Harness(properties).use { harness ->
                harness.start()
                assertTrue(harness.outbox.offer(TestEvents.event()))

                await().atMost(Duration.ofSeconds(5)).untilAsserted {
                    assertEquals(1, server.acceptedIds().size)
                }

                val requests = server.requests()
                assertTrue(requests.size >= 2)
                val gap = Duration.between(requests[0].receivedAt, requests[1].receivedAt)
                assertTrue(gap >= Duration.ofMillis(900), "gap=$gap")
            }
        }
    }

    @Test
    fun `writes permanent errors to dlq and does not retry`() {
        MockIngressServer().use { server ->
            server.respondWith { MockResponse(400, body = "invalid event") }
            val dlqPath = tempDir.resolve("permanent-dlq.jsonl")
            val event = TestEvents.event()

            Harness(properties(server.url, dlqPath = dlqPath)).use { harness ->
                harness.start()
                assertTrue(harness.outbox.offer(event))

                await().atMost(Duration.ofSeconds(5)).untilAsserted {
                    assertTrue(
                        Files.exists(dlqPath) && Files.readString(dlqPath).contains(event.eventId),
                    )
                }
                Thread.sleep(300)

                assertEquals(1, server.requestCount())
                assertEquals(1.0, harness.metrics.dlq.count())
                assertEquals(0, harness.outbox.pending())
            }
        }
    }

    @Test
    fun `treats conflict as an already accepted duplicate`() {
        MockIngressServer().use { server ->
            server.respondWith { MockResponse(409) }

            Harness(properties(server.url)).use { harness ->
                harness.start()
                assertTrue(harness.outbox.offer(TestEvents.event()))

                await().atMost(Duration.ofSeconds(5)).untilAsserted {
                    assertEquals(1, server.requestCount())
                }
                Thread.sleep(300)

                assertEquals(1.0, harness.metrics.sent.count())
                assertEquals(0.0, harness.metrics.dlq.count())
                assertEquals(0, harness.outbox.pending())
            }
        }
    }

    private fun properties(
        ingressUrl: String,
        senderThreads: Int = 8,
        dlqPath: Path = tempDir.resolve("dlq.jsonl"),
        baseDelay: Duration = Duration.ofMillis(50),
        maxDelay: Duration = Duration.ofMillis(200),
    ): PublisherProperties =
        PublisherProperties(
            ingressUrl = ingressUrl,
            targetRate = 100,
            stationCount = 10,
            connectorsPerStation = 1,
            bufferCapacity = 1_000,
            senderThreads = senderThreads,
            apiKey = "test-key",
            dlqPath = dlqPath,
            retry =
                PublisherProperties.RetryProperties(
                    baseDelay = baseDelay,
                    maxDelay = maxDelay,
                    multiplier = 1.0,
                    jitter = 0.0,
                ),
        )

    private class Harness(
        properties: PublisherProperties,
    ) : AutoCloseable {
        private val registry = SimpleMeterRegistry()
        val metrics = PublisherMetrics(registry)
        val outbox = Outbox(properties.bufferCapacity, registry)
        private val httpClient = HttpClient.newBuilder().build()
        private val sender = TelemetrySender(httpClient, properties, metrics, Clock.systemUTC())
        private val dlq = DlqWriter(properties, metrics)
        private val pool = SenderPool(outbox, sender, dlq, properties, metrics)

        fun start() = pool.start()

        override fun close() {
            pool.stop()
            httpClient.close()
        }
    }
}
