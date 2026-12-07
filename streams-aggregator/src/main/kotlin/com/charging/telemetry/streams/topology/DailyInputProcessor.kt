package com.charging.telemetry.streams.topology

import com.charging.telemetry.streams.model.AggregateMetrics
import org.apache.kafka.streams.kstream.Windowed
import org.apache.kafka.streams.processor.api.Processor
import org.apache.kafka.streams.processor.api.ProcessorSupplier
import org.apache.kafka.streams.processor.api.Record

/**
 * Превращает закрытое часовое окно во вход суточного агрегатора.
 *
 * Время записи выставляется в конец часа минус 1 мс: иначе событие на границе
 * суток попало бы в следующий календарный день.
 */
class DailyInputProcessor : Processor<Windowed<String>, AggregateMetrics, String, AggregateMetrics> {
    private lateinit var context: org.apache.kafka.streams.processor.api.ProcessorContext<String, AggregateMetrics>

    override fun init(context: org.apache.kafka.streams.processor.api.ProcessorContext<String, AggregateMetrics>) {
        this.context = context
    }

    override fun process(record: Record<Windowed<String>, AggregateMetrics>) {
        val window = record.key().window()
        context.forward(
            Record(
                record.key().key(),
                record.value(),
                window.end() - 1,
                record.headers(),
            ),
        )
    }

    class Supplier : ProcessorSupplier<Windowed<String>, AggregateMetrics, String, AggregateMetrics> {
        override fun get(): Processor<Windowed<String>, AggregateMetrics, String, AggregateMetrics> =
            DailyInputProcessor()
    }
}
