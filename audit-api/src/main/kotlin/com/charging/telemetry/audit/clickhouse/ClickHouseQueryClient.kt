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
                    if (properties.password.isNotEmpty()) {
                        header("X-ClickHouse-User", properties.username)
                        header("X-ClickHouse-Key", properties.password)
                    }
                }.build()

        return httpClient.send(request, handler)
    }

    private fun uri(params: Map<String, String>): URI {
        val query =
            buildMap {
                put("database", properties.database)
                put("max_execution_time", properties.maxExecutionTime.seconds.toString())
                put("output_format_json_quote_64bit_integers", "0")
                params.forEach { (key, value) -> put("param_$key", value) }
            }.entries.joinToString("&") { (key, value) ->
                "$key=${URLEncoder.encode(value, StandardCharsets.UTF_8)}"
            }
        return URI.create("${properties.url.trimEnd('/')}/?$query")
    }
}

class ClickHouseQueryException(
    val status: Int,
    body: String,
) : RuntimeException("ClickHouse вернул $status: ${body.take(1000)}")
