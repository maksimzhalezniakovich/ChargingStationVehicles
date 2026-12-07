package com.charging.telemetry.loader.clickhouse

import org.springframework.boot.ApplicationArguments
import org.springframework.boot.ApplicationRunner
import org.springframework.core.io.ClassPathResource
import org.springframework.stereotype.Component

/**
 * Применяет схему при старте. `CREATE TABLE IF NOT EXISTS` делает это безопасным
 * и для чистого volume, и для уже существующей базы.
 */
@Component
class ClickHouseSchemaInitializer(
    private val client: ClickHouseClient,
) : ApplicationRunner {
    override fun run(args: ApplicationArguments) {
        statements().forEach(client::execute)
    }

    internal fun statements(): List<String> {
        val sql =
            ClassPathResource(SCHEMA_PATH)
                .inputStream
                .bufferedReader()
                .use { it.readText() }

        return sql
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
