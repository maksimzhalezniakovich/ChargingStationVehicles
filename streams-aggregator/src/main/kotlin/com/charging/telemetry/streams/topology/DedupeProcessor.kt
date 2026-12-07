package com.charging.telemetry.streams.topology

import com.charging.telemetry.contracts.TelemetryJson
import com.charging.telemetry.contracts.model.TelemetryEvent
import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.MeterRegistry
import org.apache.kafka.streams.processor.api.Processor
import org.apache.kafka.streams.processor.api.ProcessorContext
import org.apache.kafka.streams.processor.api.ProcessorSupplier
import org.apache.kafka.streams.processor.api.Record
import org.apache.kafka.streams.state.WindowStore
import org.slf4j.LoggerFactory

/**
 * Парсит сырое JSON-событие и пропускает его дальше только один раз.
 *
 * `event_id` уникален для события и повторяется при retry, поэтому окно
 * дедупликации ключуется именно им. Window store ограничивает состояние
 * горизонтом [StreamsProperties.dedupeRetention].
 */
class DedupeProcessor(
    private val dedupeWindowMs: Long,
    meterRegistry: MeterRegistry,
) : Processor<String, String, String, TelemetryEvent> {
    private val log = LoggerFactory.getLogger(javaClass)
    private val duplicates: Counter = meterRegistry.counter("streams.dedupe.duplicates")
    private val parseErrors: Counter = meterRegistry.counter("streams.raw.parse_errors")
    private val accepted: Counter = meterRegistry.counter("streams.dedupe.accepted")

    private lateinit var context: ProcessorContext<String, TelemetryEvent>
    private lateinit var store: WindowStore<String, String>

    override fun init(context: ProcessorContext<String, TelemetryEvent>) {
        this.context = context
        this.store = context.getStateStore(STORE_NAME)
    }

    override fun process(record: Record<String, String>) {
        val json = record.value() ?: return
        val event =
            try {
                TelemetryJson.fromJson<TelemetryEvent>(json)
            } catch (e: Exception) {
                parseErrors.increment()
                log.warn("Не удалось разобрать событие из {}: {}", record.key(), e.message)
                return
            }

        val eventTs = event.eventTs.toEpochMilli()
        val windowStart = eventTs - Math.floorMod(eventTs, dedupeWindowMs)

        if (store.fetch(event.eventId, windowStart) != null) {
            duplicates.increment()
            return
        }

        store.put(event.eventId, MARKER, windowStart)
        accepted.increment()
        context.forward(Record(record.key(), event, record.timestamp(), record.headers()))
    }

    class Supplier(
        private val dedupeWindowMs: Long,
        private val meterRegistry: MeterRegistry,
    ) : ProcessorSupplier<String, String, String, TelemetryEvent> {
        override fun get(): Processor<String, String, String, TelemetryEvent> =
            DedupeProcessor(dedupeWindowMs, meterRegistry)
    }

    companion object {
        const val STORE_NAME: String = "dedupe-store"
        private const val MARKER: String = "1"
    }
}
