package com.charging.telemetry.streams

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication

@SpringBootApplication
class StreamsAggregatorApplication

fun main(args: Array<String>) {
    runApplication<StreamsAggregatorApplication>(*args)
}
