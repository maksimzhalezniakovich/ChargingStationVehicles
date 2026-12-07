package com.charging.telemetry.loader

import com.charging.telemetry.loader.config.ClickHouseProperties
import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.boot.runApplication
import org.springframework.scheduling.annotation.EnableScheduling

@SpringBootApplication
@EnableScheduling
@EnableConfigurationProperties(ClickHouseProperties::class)
class ClickHouseLoaderApplication

fun main(args: Array<String>) {
    runApplication<ClickHouseLoaderApplication>(*args)
}
