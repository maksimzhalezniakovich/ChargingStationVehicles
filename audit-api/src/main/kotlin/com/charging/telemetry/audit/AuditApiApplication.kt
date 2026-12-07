package com.charging.telemetry.audit

import com.charging.telemetry.audit.config.AuditProperties
import com.charging.telemetry.audit.config.ClickHouseProperties
import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.boot.runApplication

@SpringBootApplication
@EnableConfigurationProperties(AuditProperties::class, ClickHouseProperties::class)
class AuditApiApplication

fun main(args: Array<String>) {
    runApplication<AuditApiApplication>(*args)
}
