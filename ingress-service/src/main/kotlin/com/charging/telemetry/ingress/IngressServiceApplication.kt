package com.charging.telemetry.ingress

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.context.properties.ConfigurationPropertiesScan
import org.springframework.boot.runApplication

@SpringBootApplication
@ConfigurationPropertiesScan
class IngressServiceApplication

fun main(args: Array<String>) {
    runApplication<IngressServiceApplication>(*args)
}
