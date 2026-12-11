package com.charging.telemetry.audit.clickhouse

import com.charging.telemetry.audit.config.ClickHouseProperties
import com.charging.telemetry.contracts.TelemetryJson
import org.springframework.stereotype.Component
import tools.jackson.databind.JsonNode
import java.io.InputStream
import java.net.URI
import java.net.URLEncoder
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.charset.StandardCharsets

/**
 * Read-only HTTP-клиент ClickHouse для Audit API.
 *
 * Запросы идут с `param_*`-параметрами, поэтому значения станции и периода
 * не склеиваются в SQL-строку. У пользователя ClickHouse (`audit`) только
 * `GRANT SELECT`, поэтому запись через этот клиент невозможна.
 */
@Component
class ClickHouseQueryClient(
    private val properties: ClickHouseProperties,
) {
    private val httpClient: HttpClient =
        HttpClient
            .newBuilder()
            .connectTimeout(properties.timeout)
            .build()

    fun execute(sql: String) {
        post(sql, emptyMap())
    }

    fun query(
        sql: String,
        params: Map<String, String> = emptyMap(),
    ): List<JsonNode> =
        post(sql, params)
            .lineSequence()
            .filter { it.isNotBlank() }
            .map { TelemetryJson.mapper.readTree(it) }
            .toList()

    fun stream(
        sql: String,
        params: Map<String, String> = emptyMap(),
    ): InputStream {
        val response = send(sql, params, HttpResponse.BodyHandlers.ofInputStream())
        if (response.statusCode() != 200) {
            val body = response.body().use { it.readBytes().toString(StandardCharsets.UTF_8) }
            throw ClickHouseQueryException(response.statusCode(), body)
        }
        return response.body()
    }

    private fun post(
        sql: String,
        params: Map<String, String>,
    ): String {
        val response = send(sql, params, HttpResponse.BodyHandlers.ofString())
        if (response.statusCode() != 200) {
            throw ClickHouseQueryException(response.statusCode(), response.body())
        }
        return response.body()
    }

    private fun <T> send(
        sql: String,
        params: Map<String, String>,
        handler: HttpResponse.BodyHandler<T>,
    ): HttpResponse<T> {
        val request =
            HttpRequest
                .newBuilder(uri(params))
                .timeout(properties.timeout)
                .header("Content-Type", "text/plain; charset=utf-8")
                .POST(HttpRequest.BodyPublishers.ofString(sql, StandardCharsets.UTF_8))
                .apply {
                    if (properties.username.isNotEmpty()) {
                        header("X-ClickHouse-User", properties.username)
                    }
                    if (properties.password.isNotEmpty()) {
                        header("X-ClickHouse-Key", properties.password)
                    }
                }.build()

        return try {
            httpClient.send(request, handler)
        } catch (e: InterruptedException) {
            Thread.currentThread().interrupt()
            throw ClickHouseQueryException(0, "interrupted while waiting for ClickHouse")
        } catch (e: java.io.IOException) {
            throw ClickHouseQueryException(0, "ClickHouse transport error: ${e.message ?: e.javaClass.simpleName}")
        }
    }

    private fun uri(params: Map<String, String>): URI {
        val query =
            buildMap {
                put("database", properties.database)
                // wait_end_of_query гарантирует, что ошибка ClickHouse после начала
                // выполнения вернёт non-200, а не оборванный ответ со статусом 200.
                put("wait_end_of_query", "1")
                put("max_execution_time", maxExecutionSeconds())
                put("max_result_bytes", properties.maxResultBytes.toString())
                put("max_memory_usage", properties.maxMemoryUsage.toString())
                put("output_format_json_quote_64bit_integers", "0")
                params.forEach { (key, value) -> put("param_$key", value) }
            }.entries.joinToString("&") { (key, value) ->
                "$key=${URLEncoder.encode(value, StandardCharsets.UTF_8)}"
            }
        return URI.create("${properties.url.trimEnd('/')}/?$query")
    }

    private fun maxExecutionSeconds(): String =
        properties.maxExecutionTime
            .toMillis()
            .let { (it + 999) / 1000 }
            .coerceAtLeast(1)
            .toString()
}

class ClickHouseQueryException(
    val status: Int,
    body: String,
) : RuntimeException("ClickHouse вернул $status: ${body.take(1000)}")
