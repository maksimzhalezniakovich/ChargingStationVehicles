package com.charging.telemetry.publisher.delivery

import com.charging.telemetry.contracts.TelemetryJson
import com.charging.telemetry.contracts.model.TelemetryEvent
import com.charging.telemetry.publisher.config.PublisherProperties
import org.springframework.stereotype.Component
import java.io.IOException
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Clock
import java.time.Duration
import java.time.ZonedDateTime
import java.time.format.DateTimeFormatter
import java.time.format.DateTimeParseException
import java.util.concurrent.TimeUnit

@Component
class TelemetrySender(
    private val httpClient: HttpClient,
    private val properties: PublisherProperties,
    private val metrics: PublisherMetrics,
    private val clock: Clock,
) {
    private val uri: URI = URI.create(properties.ingressUrl.trimEnd('/') + TELEMETRY_PATH)

    fun send(event: TelemetryEvent): SendResult {
        val startedAt = System.nanoTime()
        return try {
            val request =
                HttpRequest
                    .newBuilder(uri)
                    .timeout(properties.requestTimeout)
                    .header("Content-Type", "application/json")
                    .header(API_KEY_HEADER, properties.apiKey)
                    .POST(HttpRequest.BodyPublishers.ofString(TelemetryJson.toJson(event)))
                    .build()

            val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())
            classify(response)
        } catch (_: InterruptedException) {
            Thread.currentThread().interrupt()
            SendResult.Retryable(null, "interrupted")
        } catch (e: IOException) {
            SendResult.Retryable(null, e.message ?: e.javaClass.simpleName)
        } catch (e: RuntimeException) {
            SendResult.Retryable(null, "cannot build request: ${e.message ?: e.javaClass.simpleName}")
        } finally {
            metrics.sendTimer.record(System.nanoTime() - startedAt, TimeUnit.NANOSECONDS)
        }
    }

    private fun classify(response: HttpResponse<String>): SendResult {
        val status = response.statusCode()
        val body = response.body().orEmpty()
        return when {
            status in 200..299 || status == 409 -> SendResult.Accepted
            status == 408 || status == 425 || status == 429 || status >= 500 ->
                SendResult.Retryable(parseRetryAfter(response), "HTTP $status")
            status in 400..499 -> SendResult.Permanent(status, body)
            else -> SendResult.Permanent(status, body)
        }
    }

    private fun parseRetryAfter(response: HttpResponse<*>): Duration? {
        val value =
            response
                .headers()
                .firstValue("Retry-After")
                .orElse(null)
                ?.trim() ?: return null
        value.toLongOrNull()?.let {
            return Duration
                .ofSeconds(it.coerceAtLeast(0))
                .coerceAtLeast(MIN_RETRY_DELAY)
                .coerceAtMost(MAX_RETRY_AFTER)
        }

        return try {
            val target = ZonedDateTime.parse(value, DateTimeFormatter.RFC_1123_DATE_TIME).toInstant()
            Duration
                .between(clock.instant(), target)
                .coerceAtLeast(MIN_RETRY_DELAY)
                .coerceAtMost(MAX_RETRY_AFTER)
        } catch (_: DateTimeParseException) {
            null
        }
    }

    companion object {
        const val API_KEY_HEADER: String = "X-API-Key"
        private const val TELEMETRY_PATH = "/v1/telemetry"
        private val MAX_RETRY_AFTER: Duration = Duration.ofHours(1)
        private val MIN_RETRY_DELAY: Duration = Duration.ofMillis(100)
    }
}
