package com.charging.telemetry.publisher

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.context.properties.ConfigurationPropertiesScan
import org.springframework.boot.runApplication

@SpringBootApplication
@ConfigurationPropertiesScan
class StationPublisherApplication

fun main(args: Array<String>) {
    runApplication<StationPublisherApplication>(*args)
}
