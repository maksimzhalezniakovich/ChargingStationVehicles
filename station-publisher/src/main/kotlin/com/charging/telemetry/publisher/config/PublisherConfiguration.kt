package com.charging.telemetry.publisher.config

import com.charging.telemetry.publisher.delivery.Outbox
import com.charging.telemetry.publisher.simulation.FleetSimulator
import com.charging.telemetry.publisher.simulation.LoadProfile
import io.micrometer.core.instrument.MeterRegistry
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import java.net.http.HttpClient
import java.time.Clock
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors

@Configuration
class PublisherConfiguration {
    @Bean
    fun clock(): Clock = Clock.systemUTC()

    @Bean(destroyMethod = "shutdownNow")
    fun httpExecutor(): ExecutorService = Executors.newVirtualThreadPerTaskExecutor()

    @Bean(destroyMethod = "close")
    fun httpClient(
        properties: PublisherProperties,
        httpExecutor: ExecutorService,
    ): HttpClient =
        HttpClient
            .newBuilder()
            .connectTimeout(properties.connectTimeout)
            .followRedirects(HttpClient.Redirect.NEVER)
            .executor(httpExecutor)
            .build()

    @Bean
    fun outbox(
        properties: PublisherProperties,
        registry: MeterRegistry,
    ): Outbox = Outbox(properties.bufferCapacity, registry)

    @Bean
    fun loadProfile(properties: PublisherProperties): LoadProfile = LoadProfile(properties.profile)

    @Bean
    fun fleetSimulator(
        properties: PublisherProperties,
        loadProfile: LoadProfile,
        clock: Clock,
    ): FleetSimulator =
        FleetSimulator(
            stationCount = properties.stationCount,
            connectorsPerStation = properties.connectorsPerStation,
            fastConnectorRatio = properties.fastConnectorRatio,
            loadProfile = loadProfile,
            clock = clock,
            randomSeed = properties.randomSeed,
        )
}
