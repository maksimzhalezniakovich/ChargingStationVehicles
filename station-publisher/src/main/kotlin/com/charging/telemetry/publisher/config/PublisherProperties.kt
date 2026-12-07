package com.charging.telemetry.publisher.config

import com.charging.telemetry.publisher.simulation.LoadProfileType
import jakarta.validation.Valid
import jakarta.validation.constraints.DecimalMax
import jakarta.validation.constraints.DecimalMin
import jakarta.validation.constraints.Min
import jakarta.validation.constraints.NotBlank
import org.springframework.boot.context.properties.ConfigurationProperties
import org.springframework.validation.annotation.Validated
import java.nio.file.Path
import java.time.Duration

@Validated
@ConfigurationProperties(prefix = "publisher")
data class PublisherProperties(
    /** Включает автоматический запуск генератора и отправщика при старте приложения. */
    val enabled: Boolean = true,
    @field:NotBlank
    val ingressUrl: String = "http://localhost:8082",
    @field:Min(1)
    val targetRate: Int = 1500,
    @field:Min(1)
    val stationCount: Int = 1500,
    @field:Min(1)
    val connectorsPerStation: Int = 1,
    val tickInterval: Duration = Duration.ofSeconds(1),
    @field:Min(1)
    val bufferCapacity: Int = 200_000,
    @field:Min(1)
    val senderThreads: Int = 200,
    @field:NotBlank
    val apiKey: String = "dev-station-key",
    val profile: LoadProfileType = LoadProfileType.CONSTANT,
    @field:DecimalMin("0.0")
    @field:DecimalMax("1.0")
    val fastConnectorRatio: Double = 0.3,
    val dlqPath: Path = Path.of("data/publisher-dlq.jsonl"),
    val randomSeed: Long? = null,
    val connectTimeout: Duration = Duration.ofSeconds(2),
    val requestTimeout: Duration = Duration.ofSeconds(5),
    val shutdownDrainTimeout: Duration = Duration.ofSeconds(10),
    @field:Valid
    val retry: RetryProperties = RetryProperties(),
) {
    init {
        require(!tickInterval.isZero && !tickInterval.isNegative) {
            "publisher.tick-interval должен быть положительным"
        }
    }

    data class RetryProperties(
        val baseDelay: Duration = Duration.ofMillis(200),
        val maxDelay: Duration = Duration.ofSeconds(30),
        @field:DecimalMin("1.0")
        val multiplier: Double = 2.0,
        @field:DecimalMin("0.0")
        @field:DecimalMax("1.0")
        val jitter: Double = 0.2,
    )
}
