package com.charging.telemetry.contracts

import tools.jackson.databind.DeserializationFeature
import tools.jackson.databind.PropertyNamingStrategies
import tools.jackson.databind.json.JsonMapper
import tools.jackson.module.kotlin.KotlinModule

/**
 * Единая JSON-конфигурация контракта: snake_case в проводе, camelCase в Kotlin.
 */
object TelemetryJson {
    val mapper: JsonMapper =
        JsonMapper
            .builder()
            .addModule(KotlinModule.Builder().build())
            .propertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE)
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .build()

    fun toJson(value: Any): String = mapper.writeValueAsString(value)

    inline fun <reified T : Any> fromJson(json: String): T = mapper.readValue(json, T::class.java)
}
