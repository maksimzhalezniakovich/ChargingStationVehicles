package com.charging.telemetry.contracts

import com.charging.telemetry.contracts.model.TelemetryEvent
import com.networknt.schema.InputFormat
import com.networknt.schema.Schema
import com.networknt.schema.SchemaRegistry
import com.networknt.schema.SchemaRegistryConfig
import com.networknt.schema.SpecificationVersion
import tools.jackson.databind.JsonNode

/**
 * Валидация событий по JSON Schema (draft 2020-12).
 *
 * Схема лежит в `contracts/src/main/resources/schemas/telemetry-event.schema.json`
 * и является источником истины для формата провода.
 */
object TelemetryContract {
    const val SCHEMA_RESOURCE: String = "/schemas/telemetry-event.schema.json"

    private val schema: Schema by lazy {
        val registry =
            SchemaRegistry.withDefaultDialect(SpecificationVersion.DRAFT_2020_12) { builder ->
                builder.schemaRegistryConfig(
                    SchemaRegistryConfig
                        .builder()
                        .formatAssertionsEnabled(true)
                        .build(),
                )
            }
        val stream =
            checkNotNull(TelemetryContract::class.java.getResourceAsStream(SCHEMA_RESOURCE)) {
                "Не найдена JSON Schema: $SCHEMA_RESOURCE"
            }
        stream.use { registry.getSchema(it) }
    }

    fun validate(event: TelemetryEvent): List<String> =
        schema.validate(TelemetryJson.mapper.valueToTree<JsonNode>(event)).map { it.message }

    fun validateJson(json: String): List<String> = schema.validate(json, InputFormat.JSON).map { it.message }
}
