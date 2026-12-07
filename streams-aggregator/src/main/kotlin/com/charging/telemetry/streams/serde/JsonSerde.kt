package com.charging.telemetry.streams.serde

import com.charging.telemetry.contracts.TelemetryJson
import com.charging.telemetry.contracts.model.AggregateRecord
import com.charging.telemetry.contracts.model.TelemetryEvent
import com.charging.telemetry.streams.model.AggregateMetrics
import org.apache.kafka.common.serialization.Deserializer
import org.apache.kafka.common.serialization.Serde
import org.apache.kafka.common.serialization.Serializer

/**
 * JSON-сериализация через общий [TelemetryJson.mapper].
 * Использует те же правила snake_case, что и контракт события.
 */
class JsonSerde<T>(
    private val type: Class<T>,
) : Serde<T> {
    private val serializer =
        Serializer<T> { _, data ->
            if (data == null) null else TelemetryJson.mapper.writeValueAsBytes(data)
        }

    private val deserializer =
        Deserializer<T> { _, data ->
            if (data == null) null else TelemetryJson.mapper.readValue(data, type)
        }

    override fun serializer(): Serializer<T> = serializer

    override fun deserializer(): Deserializer<T> = deserializer
}

object StreamsSerdes {
    val telemetryEvent: Serde<TelemetryEvent> = JsonSerde(TelemetryEvent::class.java)
    val aggregateMetrics: Serde<AggregateMetrics> = JsonSerde(AggregateMetrics::class.java)
    val aggregateRecord: Serde<AggregateRecord> = JsonSerde(AggregateRecord::class.java)
}
