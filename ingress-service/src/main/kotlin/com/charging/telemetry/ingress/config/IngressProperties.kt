package com.charging.telemetry.ingress.config

import jakarta.validation.Valid
import jakarta.validation.constraints.Min
import jakarta.validation.constraints.NotBlank
import org.springframework.boot.context.properties.ConfigurationProperties
import org.springframework.validation.annotation.Validated
import java.time.Duration

@Validated
@ConfigurationProperties(prefix = "ingress")
data class IngressProperties(
    @field:NotBlank
    val apiKeyHeader: String = "X-API-Key",
    @field:Min(1)
    val maxBodyBytes: Long = 64 * 1024,
    val kafkaAckTimeout: Duration = Duration.ofSeconds(5),
    @field:Valid
    val topics: Topics = Topics(),
    @field:Valid
    val rateLimit: RateLimit = RateLimit(),
    @field:Valid
    val cache: CacheSettings = CacheSettings(),
) {
    data class Topics(
        @field:NotBlank
        val raw: String = "telemetry.raw",
        @field:NotBlank
        val dlq: String = "telemetry.dlq",
        @field:Min(1)
        val rawPartitions: Int = 12,
        @field:Min(1)
        val dlqPartitions: Int = 3,
        @field:Min(1)
        val replicationFactor: Int = 1,
    )

    data class RateLimit(
        @field:Min(1)
        val requestsPerSecond: Int = 10,
        @field:Min(1)
        val burst: Int = 10,
    )

    data class CacheSettings(
        val apiKeyTtl: Duration = Duration.ofSeconds(60),
        val stationTtl: Duration = Duration.ofSeconds(60),
        @field:Min(1)
        val maxSize: Long = 10_000,
    )
}
