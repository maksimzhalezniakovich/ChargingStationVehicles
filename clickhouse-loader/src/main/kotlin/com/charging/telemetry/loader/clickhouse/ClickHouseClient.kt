package com.charging.telemetry.loader.clickhouse

import com.charging.telemetry.loader.config.ClickHouseProperties
import org.springframework.stereotype.Component
import java.net.URI
import java.net.URLEncoder
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.charset.StandardCharsets

/**
 * Минимальный HTTP-клиент ClickHouse.
 *
 * Вставка идёт через `FORMAT JSONEachRow`: это позволяет отправлять батч
 * одной строкой и не тащить JDBC-драйвер в загрузчик.
 */
@Component
class ClickHouseClient(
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

    fun insert(
        table: String,
        rows: List<String>,
    ) {
        require(rows.isNotEmpty()) { "Нельзя вставить пустой батч в $table" }
        val query = "INSERT INTO $table FORMAT JSONEachRow"
        post(rows.joinToString("\n"), mapOf("query" to query))
    }

    fun query(sql: String): String = post(sql, emptyMap())

    private fun post(
        body: String,
        extraParams: Map<String, String>,
    ): String {
        val params =
            buildMap {
                put("database", properties.database)
                putAll(extraParams)
            }.entries.joinToString("&") { (key, value) ->
                "$key=${URLEncoder.encode(value, StandardCharsets.UTF_8)}"
            }

        val requestBuilder =
            HttpRequest
                .newBuilder(URI.create("${properties.url.trimEnd('/')}/?$params"))
                .timeout(properties.timeout)
                .header("Content-Type", "text/plain; charset=utf-8")
                .POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8))
        if (properties.username.isNotEmpty()) {
            requestBuilder.header("X-ClickHouse-User", properties.username)
        }
        if (properties.password.isNotEmpty()) {
            requestBuilder.header("X-ClickHouse-Key", properties.password)
        }

        val response = httpClient.send(requestBuilder.build(), HttpResponse.BodyHandlers.ofString())
        if (response.statusCode() != 200) {
            throw ClickHouseException(response.statusCode(), response.body())
        }
        return response.body()
    }
}

class ClickHouseException(
    val status: Int,
    body: String,
) : RuntimeException("ClickHouse вернул $status: ${body.take(1000)}")
