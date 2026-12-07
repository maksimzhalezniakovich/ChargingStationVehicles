package com.charging.telemetry.loader.config

import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.kafka.listener.DefaultErrorHandler
import org.springframework.util.backoff.FixedBackOff

@Configuration
class KafkaConfiguration {
    /**
     * Повторяет неудачную вставку, но не подтверждает offset после исчерпания
     * попыток: батч будет перечитан после рестарта, а дедупликация не даст
     * продублировать строки.
     */
    @Bean
    fun commonErrorHandler(): DefaultErrorHandler =
        DefaultErrorHandler(FixedBackOff(RETRY_INTERVAL_MS, MAX_RETRIES)).apply {
            setAckAfterHandle(false)
        }

    private companion object {
        const val RETRY_INTERVAL_MS = 1_000L
        const val MAX_RETRIES = 10L
    }
}
