package com.charging.telemetry.audit.config

import jakarta.validation.Valid
import jakarta.validation.constraints.Min
import org.springframework.boot.context.properties.ConfigurationProperties
import org.springframework.validation.annotation.Validated

@Validated
@ConfigurationProperties(prefix = "audit")
data class AuditProperties(
    @field:Min(1)
    val defaultPageSize: Int = 100,
    @field:Min(1)
    val maxPageSize: Int = 1000,
    @field:Min(1)
    val defaultRangeDays: Long = 30,
    @field:Min(1)
    val maxExportRows: Int = 1_000_000,
    /** Если задан, все запросы к /v1 требуют этот ключ в X-API-Key. */
    val apiKey: String = "",
    @field:Valid
    val rateLimit: RateLimit = RateLimit(),
) {
    data class RateLimit(
        /** 0 — ограничение выключено (локальный стенд). */
        @field:Min(0)
        val requestsPerSecond: Int = 0,
        @field:Min(1)
        val burst: Int = 100,
    )
}
