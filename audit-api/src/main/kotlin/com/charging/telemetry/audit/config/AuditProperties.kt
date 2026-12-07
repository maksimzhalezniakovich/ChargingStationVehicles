package com.charging.telemetry.audit.config

import org.springframework.boot.context.properties.ConfigurationProperties

@ConfigurationProperties(prefix = "audit")
data class AuditProperties(
    val defaultPageSize: Int = 100,
    val maxPageSize: Int = 1000,
    val defaultRangeDays: Long = 30,
    val maxExportRows: Int = 1_000_000,
)
