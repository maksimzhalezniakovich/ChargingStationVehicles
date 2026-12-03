package com.charging.telemetry.publisher.load

import com.charging.telemetry.publisher.config.PublisherProperties
import com.charging.telemetry.publisher.delivery.DlqWriter
import com.charging.telemetry.publisher.delivery.Outbox
import com.charging.telemetry.publisher.delivery.PublisherMetrics
import com.charging.telemetry.publisher.delivery.SenderPool
import com.charging.telemetry.publisher.delivery.TelemetrySender
import com.charging.telemetry.publisher.runtime.FleetGenerator
import com.charging.telemetry.publisher.runtime.PublisherRuntime
import com.charging.telemetry.publisher.simulation.FleetSimulator
import com.charging.telemetry.publisher.simulation.LoadProfile
import com.charging.telemetry.publisher.simulation.LoadProfileType
import com.charging.telemetry.publisher.support.MockIngressServer
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable
import org.junit.jupiter.api.io.TempDir
import java.net.http.HttpClient
import java.nio.file.Path
import java.time.Clock
import java.time.Duration
import java.util.concurrent.Executors
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * Нагрузочная проверка 1500 rps.
 *
 * Запускается только вручную:
 * `PUBLISHER_LOAD_TEST=true ./gradlew :station-publisher:test --tests "*PublisherLoadTest*"`
 */
@EnabledIfEnvironmentVariable(named = "PUBLISHER_LOAD_TEST", matches = "true")
class PublisherLoadTest {
    @TempDir
    lateinit var tempDir: Path

    @Test
    fun `sustains 1500 events per second`() {
        MockIngressServer(workerThreads = 32).use { server ->
            val properties =
                PublisherProperties(
                    ingressUrl = server.url,
                    targetRate = 1500,
                    stationCount = 1500,
                    connectorsPerStation = 1,
                    tickInterval = Duration.ofSeconds(1),
                    bufferCapacity = 50_000,
                    senderThreads = 32,
                    apiKey = "load-key",
                    dlqPath = tempDir.resolve("load-dlq.jsonl"),
                    shutdownDrainTimeout = Duration.ofSeconds(10),
                    retry =
                        PublisherProperties.RetryProperties(
                            baseDelay = Duration.ofMillis(100),
                            maxDelay = Duration.ofSeconds(1),
                            multiplier = 2.0,
                            jitter = 0.0,
                        ),
                )

            val registry = SimpleMeterRegistry()
            val metrics = PublisherMetrics(registry)
            val outbox = Outbox(properties.bufferCapacity, registry)
            val httpClient =
                HttpClient
                    .newBuilder()
                    .executor(Executors.newVirtualThreadPerTaskExecutor())
                    .build()
            val sender = TelemetrySender(httpClient, properties, metrics, Clock.systemUTC())
            val dlqWriter = DlqWriter(properties, metrics)
            val senderPool = SenderPool(outbox, sender, dlqWriter, properties, metrics)
            val simulator =
                FleetSimulator(
                    stationCount = properties.stationCount,
                    connectorsPerStation = properties.connectorsPerStation,
                    fastConnectorRatio = properties.fastConnectorRatio,
                    loadProfile = LoadProfile(LoadProfileType.CONSTANT),
                    clock = Clock.systemUTC(),
                    randomSeed = 42,
                )
            val generator = FleetGenerator(simulator, outbox, properties, metrics)
            val runtime = PublisherRuntime(properties, generator, senderPool, outbox)

            val startedAt = System.nanoTime()
            runtime.start()
            Thread.sleep(1_000)
            val generatedAfterWarmup = metrics.generated.count()
            Thread.sleep(4_000)
            val generatedInWindow = metrics.generated.count() - generatedAfterWarmup
            runtime.stop()
            val elapsed = Duration.ofNanos(System.nanoTime() - startedAt)

            val generated = metrics.generated.count().toLong()
            val accepted = server.acceptedIds().size
            val steadyRps = generatedInWindow / 4.0
            println(
                "load: generated=$generated accepted=$accepted " +
                    "elapsed=${elapsed.toMillis()}ms steadyRps=${"%.1f".format(steadyRps)}",
            )

            assertTrue(steadyRps >= 1_350.0, "steadyRps=$steadyRps")
            assertEquals(generated.toInt(), accepted)
            assertEquals(0, outbox.pending())

            httpClient.close()
        }
    }
}
