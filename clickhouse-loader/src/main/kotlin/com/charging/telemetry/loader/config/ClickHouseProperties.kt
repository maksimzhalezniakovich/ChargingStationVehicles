package com.charging.telemetry.loader.config

import org.springframework.boot.context.properties.ConfigurationProperties
import java.time.Duration

@ConfigurationProperties(prefix = "clickhouse")
data class ClickHouseProperties(
    val url: String = "http://localhost:8123",
    val database: String = "telemetry",
    val username: String = "default",
    val password: String = "",
    val timeout: Duration = Duration.ofSeconds(30),
    val loader: Loader = Loader(),
    val rollups: Rollups = Rollups(),
) {
    data class Loader(
        val rawTopic: String = "telemetry.raw",
        val hourlyTopic: String = "telemetry.agg.hourly",
        val dailyTopic: String = "telemetry.agg.daily",
        val dlqTopic: String = "telemetry.dlq",
    )

    data class Rollups(
        val enabled: Boolean = true,
        val weeklyLookbackDays: Int = 35,
        val monthlyLookbackDays: Int = 400,
    )
}
