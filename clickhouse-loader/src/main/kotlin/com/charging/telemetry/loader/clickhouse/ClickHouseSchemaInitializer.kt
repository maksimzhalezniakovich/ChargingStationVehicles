package com.charging.telemetry.loader.clickhouse

import com.charging.telemetry.loader.config.ClickHouseProperties
import org.springframework.context.SmartLifecycle
import org.springframework.core.io.ClassPathResource
import org.springframework.stereotype.Component
import java.util.concurrent.atomic.AtomicBoolean

/**
 * Применяет схему при старте. `CREATE TABLE IF NOT EXISTS` делает это безопасным
 * и для чистого volume, и для уже существующей базы.
 *
 * Реализован как [SmartLifecycle] с минимальной фазой, чтобы таблицы были созданы
 * до запуска Kafka-контейнеров: `ApplicationRunner` выполняется уже после старта
 * listener'ов, и первый батч на чистой БД мог уйти в ретраи.
 */
@Component
class ClickHouseSchemaInitializer(
    private val client: ClickHouseClient,
    private val properties: ClickHouseProperties,
) : SmartLifecycle {
    private val running = AtomicBoolean(false)

    override fun start() {
        if (!running.compareAndSet(false, true)) return
        statements().forEach(client::execute)
    }

    override fun stop() {
        running.set(false)
    }

    override fun isRunning(): Boolean = running.get()

    override fun getPhase(): Int = Int.MIN_VALUE

    override fun isAutoStartup(): Boolean = true

    internal fun statements(): List<String> {
        val sql =
            ClassPathResource(SCHEMA_PATH)
                .inputStream
                .bufferedReader()
                .use { it.readText() }

        return sql
            .replace("telemetry.", "${properties.database}.")
            .lineSequence()
            .filterNot { it.trimStart().startsWith("--") }
            .joinToString("\n")
            .split(";")
            .map { it.trim() }
            .filter { it.isNotEmpty() }
    }

    private companion object {
        const val SCHEMA_PATH = "schema/clickhouse.sql"
    }
}
