package com.charging.telemetry.loader.config

import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.kafka.listener.DefaultErrorHandler
import org.springframework.util.backoff.FixedBackOff

@Configuration
class KafkaConfiguration {
    /**
     * Повторяет неудачную вставку бесконечно, пока ClickHouse не восстановится.
     *
     * Нельзя останавливаться после фиксированного числа попыток: batch-listener
     * без recoverer'а выбрасывает батч («Records discarded») и не делает seek,
     * а следующий успешный батч коммитит более высокий offset — подтверждённые
     * события теряются. Бесконечный retry сохраняет позицию до восстановления.
     */
    @Bean
    fun commonErrorHandler(): DefaultErrorHandler =
        DefaultErrorHandler(FixedBackOff(RETRY_INTERVAL_MS, FixedBackOff.UNLIMITED_ATTEMPTS)).apply {
            setAckAfterHandle(false)
        }

    private companion object {
        const val RETRY_INTERVAL_MS = 1_000L
    }
}
