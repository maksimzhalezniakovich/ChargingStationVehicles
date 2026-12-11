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
    /** Потолок объёма ответа ClickHouse: защита Audit API от OOM на широких запросах. */
    val maxResultBytes: Long = 512L * 1024 * 1024,
    /** Потолок памяти одного запроса на стороне ClickHouse. */
    val maxMemoryUsage: Long = 1024L * 1024 * 1024,
)
