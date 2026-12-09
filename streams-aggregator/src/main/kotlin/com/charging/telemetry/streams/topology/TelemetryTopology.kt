package com.charging.telemetry.streams.topology

import com.charging.telemetry.contracts.model.AggregateRecord
import com.charging.telemetry.contracts.model.TelemetryEvent
import com.charging.telemetry.streams.config.StreamsProperties
import com.charging.telemetry.streams.model.AggregateMetrics
import com.charging.telemetry.streams.model.toRecord
import com.charging.telemetry.streams.serde.StreamsSerdes
import io.micrometer.core.instrument.MeterRegistry
import org.apache.kafka.common.serialization.Serdes
import org.apache.kafka.common.utils.Bytes
import org.apache.kafka.streams.KeyValue
import org.apache.kafka.streams.StreamsBuilder
import org.apache.kafka.streams.Topology
import org.apache.kafka.streams.kstream.Consumed
import org.apache.kafka.streams.kstream.Grouped
import org.apache.kafka.streams.kstream.KStream
import org.apache.kafka.streams.kstream.KTable
import org.apache.kafka.streams.kstream.Materialized
import org.apache.kafka.streams.kstream.Named
import org.apache.kafka.streams.kstream.Produced
import org.apache.kafka.streams.kstream.Repartitioned
import org.apache.kafka.streams.kstream.Suppressed
import org.apache.kafka.streams.kstream.TimeWindows
import org.apache.kafka.streams.kstream.Windowed
import org.apache.kafka.streams.state.Stores
import org.apache.kafka.streams.state.WindowStore
import java.time.Duration
import java.time.Instant

/**
 * Топология: raw → дедупликация по event_id → keyBy(station, connector) →
 * часовое tumbling-окно → суточный роллап из часовых агрегатов.
 */
class TelemetryTopology(
    private val properties: StreamsProperties,
    private val meterRegistry: MeterRegistry,
) {
    fun build(builder: StreamsBuilder): Topology {
        require(properties.dedupeRetention > properties.dedupeWindow) {
            "streams.dedupe-retention должен быть больше streams.dedupe-window"
        }
        require(properties.dailyGrace >= properties.grace) {
            "streams.daily-grace должен быть не меньше streams.grace"
        }

        builder.addStateStore(
            Stores.windowStoreBuilder(
                Stores.persistentWindowStore(
                    DedupeProcessor.STORE_NAME,
                    properties.dedupeRetention,
                    properties.dedupeWindow,
                    false,
                ),
                Serdes.String(),
                Serdes.String(),
            ),
        )

        val raw: KStream<String, String> =
            builder.stream(
                properties.rawTopic,
                Consumed
                    .with(Serdes.String(), Serdes.String())
                    .withTimestampExtractor(TelemetryTimestampExtractor(properties.maxFutureSkew.toMillis())),
            )

        val deduped: KStream<String, TelemetryEvent> =
            raw.process(
                DedupeProcessor.Supplier(properties.dedupeWindow.toMillis(), meterRegistry),
                Named.`as`("dedupe-by-event-id"),
                DedupeProcessor.STORE_NAME,
            )

        val keyed: KStream<String, TelemetryEvent> =
            deduped
                .selectKey({ _, event -> key(event.stationId, event.connectorId) }, Named.`as`("key-by-connector"))
                .repartition(
                    Repartitioned
                        .with(Serdes.String(), StreamsSerdes.telemetryEvent)
                        .withName("by-station-connector"),
                )

        val hourly: KTable<Windowed<String>, AggregateMetrics> =
            keyed
                .groupByKey(Grouped.with(Serdes.String(), StreamsSerdes.telemetryEvent))
                .windowedBy(TimeWindows.ofSizeAndGrace(properties.windowSize, properties.grace))
                .aggregate(
                    { AggregateMetrics() },
                    { _, event, aggregate -> aggregate.add(event) },
                    Named.`as`("hourly-aggregate"),
                    Materialized
                        .`as`<String, AggregateMetrics, WindowStore<Bytes, ByteArray>>("hourly-aggregate")
                        .withKeySerde(Serdes.String())
                        .withValueSerde(StreamsSerdes.aggregateMetrics),
                ).suppress(
                    Suppressed
                        .untilWindowCloses(
                            Suppressed.BufferConfig
                                .unbounded()
                                .withMaxRecords(properties.suppressMaxRecords),
                        ).withName("hourly-suppress"),
                )

        hourly
            .toStream()
            .map({ windowed, aggregate -> toRecord(windowed, aggregate, "hour") }, Named.`as`("hourly-output"))
            .to(properties.hourlyTopic, Produced.with(Serdes.String(), StreamsSerdes.aggregateRecord))

        val daily: KTable<Windowed<String>, AggregateMetrics> =
            hourly
                .toStream()
                .process(DailyInputProcessor.Supplier(), Named.`as`("daily-input"))
                .groupByKey(Grouped.with(Serdes.String(), StreamsSerdes.aggregateMetrics))
                .windowedBy(TimeWindows.ofSizeAndGrace(DAILY_WINDOW, properties.dailyGrace))
                .aggregate(
                    { AggregateMetrics() },
                    { _, hourlyAggregate, aggregate -> aggregate.merge(hourlyAggregate) },
                    Named.`as`("daily-aggregate"),
                    Materialized
                        .`as`<String, AggregateMetrics, WindowStore<Bytes, ByteArray>>("daily-aggregate")
                        .withKeySerde(Serdes.String())
                        .withValueSerde(StreamsSerdes.aggregateMetrics),
                ).suppress(
                    Suppressed
                        .untilWindowCloses(
                            Suppressed.BufferConfig
                                .unbounded()
                                .withMaxRecords(properties.suppressMaxRecords),
                        ).withName("daily-suppress"),
                )

        daily
            .toStream()
            .map({ windowed, aggregate -> toRecord(windowed, aggregate, "day") }, Named.`as`("daily-output"))
            .to(properties.dailyTopic, Produced.with(Serdes.String(), StreamsSerdes.aggregateRecord))

        return builder.build()
    }

    private fun toRecord(
        windowed: Windowed<String>,
        aggregate: AggregateMetrics,
        granularity: String,
    ): KeyValue<String, AggregateRecord> {
        val stationId = windowed.key().substringBefore(KEY_SEPARATOR)
        val connectorId = windowed.key().substringAfter(KEY_SEPARATOR)
        val window = windowed.window()
        val record =
            aggregate.toRecord(
                stationId = stationId,
                connectorId = connectorId,
                granularity = granularity,
                windowStart = Instant.ofEpochMilli(window.start()),
                windowEnd = Instant.ofEpochMilli(window.end()),
            )
        return KeyValue(
            "${windowed.key()}$KEY_SEPARATOR${window.start()}",
            record,
        )
    }

    private companion object {
        val DAILY_WINDOW: Duration = Duration.ofDays(1)
        const val KEY_SEPARATOR: Char = '|'

        fun key(
            stationId: String,
            connectorId: String,
        ): String = "$stationId$KEY_SEPARATOR$connectorId"
    }
}
