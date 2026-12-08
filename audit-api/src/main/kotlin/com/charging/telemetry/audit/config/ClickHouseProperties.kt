package com.charging.telemetry.audit.config

import org.springframework.boot.context.properties.ConfigurationProperties
import java.time.Duration

@ConfigurationProperties(prefix = "clickhouse")
data class ClickHouseProperties(
    val url: String = "http://localhost:8123",
    val database: String = "telemetry",
    val username: String = "audit",
    val password: String = "audit",
    val timeout: Duration = Duration.ofSeconds(30),
    val maxExecutionTime: Duration = Duration.ofSeconds(30),
)
