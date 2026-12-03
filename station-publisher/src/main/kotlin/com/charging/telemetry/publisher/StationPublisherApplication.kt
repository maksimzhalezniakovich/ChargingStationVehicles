package com.charging.telemetry.publisher

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication

@SpringBootApplication
class StationPublisherApplication

fun main(args: Array<String>) {
    runApplication<StationPublisherApplication>(*args)
}
