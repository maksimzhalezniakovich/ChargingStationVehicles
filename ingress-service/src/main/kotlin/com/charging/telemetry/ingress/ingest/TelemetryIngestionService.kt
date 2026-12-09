package com.charging.telemetry.ingress.ingest

import com.charging.telemetry.contracts.TelemetryContract
import com.charging.telemetry.contracts.TelemetryJson
import com.charging.telemetry.contracts.model.TelemetryEvent
import com.charging.telemetry.ingress.config.IngressProperties
import com.charging.telemetry.ingress.kafka.DlqPublisher
import com.charging.telemetry.ingress.kafka.PublishResult
import com.charging.telemetry.ingress.kafka.TelemetryPublisher
import com.charging.telemetry.ingress.metrics.IngressMetrics
import com.charging.telemetry.ingress.ratelimit.StationRateLimiter
import com.charging.telemetry.ingress.registry.ApiKeyHasher
import com.charging.telemetry.ingress.registry.RegistryService
import org.springframework.http.HttpStatus
import org.springframework.http.ResponseEntity
import org.springframework.stereotype.Service
import tools.jackson.core.JacksonException
import tools.jackson.databind.JsonNode
import java.nio.charset.StandardCharsets
import java.time.Clock

@Service
class TelemetryIngestionService(
    private val properties: IngressProperties,
    private val registryService: RegistryService,
    private val rateLimiter: StationRateLimiter,
    private val telemetryPublisher: TelemetryPublisher,
    private val dlqPublisher: DlqPublisher,
    private val metrics: IngressMetrics,
    private val clock: Clock,
) {
    fun ingest(
        apiKey: String?,
        bodyBytes: ByteArray,
    ): ResponseEntity<*> {
        val rawBody = String(bodyBytes, StandardCharsets.UTF_8)
        if (bodyBytes.size > properties.maxBodyBytes) {
            return error(HttpStatus.CONTENT_TOO_LARGE, "payload_too_large", "request body exceeds limit")
        }

        val key = registryService.authenticate(apiKey) ?: return unauthorized()

        val tree =
            try {
                TelemetryJson.mapper.readTree(rawBody)
            } catch (_: JacksonException) {
                dlq(rawBody, null, "invalid_json", listOf("body is not valid JSON"))
                return rejected(HttpStatus.BAD_REQUEST, "invalid_json", "body is not valid JSON")
            }

        val stationId = tree.text("station_id")
        val connectorId = tree.text("connector_id")
        if (stationId == null ||
            connectorId == null ||
            !ID_PATTERN.matches(stationId) ||
            !ID_PATTERN.matches(connectorId)
        ) {
            val errors = TelemetryContract.validateJson(rawBody)
            dlq(
                rawBody,
                stationId,
                "schema",
                errors.ifEmpty { listOf("station_id and connector_id are required") },
            )
            return rejected(
                HttpStatus.BAD_REQUEST,
                "schema_validation_failed",
                "station_id and connector_id are required",
            )
        }

        if (!registryService.authorize(key, stationId, connectorId)) {
            return rejected(HttpStatus.FORBIDDEN, "forbidden", "station or connector is not allowed")
        }

        if (!rateLimiter.tryAcquire(stationId)) {
            metrics.rateLimited.increment()
            return error(
                HttpStatus.TOO_MANY_REQUESTS,
                "rate_limited",
                "rate limit exceeded for station $stationId",
                retryAfter = "1",
            )
        }

        val validationErrors = TelemetryContract.validateJson(rawBody)
        if (validationErrors.isNotEmpty()) {
            dlq(rawBody, stationId, "schema", validationErrors)
            return rejected(
                HttpStatus.BAD_REQUEST,
                "schema_validation_failed",
                validationErrors.take(MAX_REPORTED_ERRORS).joinToString("; "),
            )
        }

        val event =
            try {
                TelemetryJson.fromJson<TelemetryEvent>(rawBody)
            } catch (_: JacksonException) {
                dlq(rawBody, stationId, "invalid_event", listOf("cannot deserialize event"))
                return rejected(HttpStatus.BAD_REQUEST, "invalid_event", "cannot deserialize event")
            }

        if (event.schemaVersion != TelemetryEvent.SCHEMA_VERSION) {
            dlq(
                rawBody,
                stationId,
                "schema",
                listOf("unsupported schema_version ${event.schemaVersion}"),
            )
            return rejected(
                HttpStatus.BAD_REQUEST,
                "schema_validation_failed",
                "unsupported schema_version ${event.schemaVersion}",
            )
        }

        val enriched =
            event.copy(
                ingestedAt = clock.instant(),
                payloadHash = ApiKeyHasher.hash(bodyBytes),
            )

        return when (telemetryPublisher.publish(enriched)) {
            PublishResult.Published -> {
                metrics.accepted.increment()
                ResponseEntity
                    .status(HttpStatus.ACCEPTED)
                    .body(IngestAccepted(eventId = event.eventId))
            }

            is PublishResult.Unavailable -> {
                metrics.rejected.increment()
                error(
                    HttpStatus.SERVICE_UNAVAILABLE,
                    "service_unavailable",
                    "Kafka is unavailable, retry later",
                    retryAfter = "5",
                )
            }
        }
    }

    private fun unauthorized(): ResponseEntity<*> {
        metrics.rejected.increment()
        return ResponseEntity
            .status(HttpStatus.UNAUTHORIZED)
            .header("WWW-Authenticate", "ApiKey")
            .body(ErrorResponse("unauthorized", "missing or invalid API key"))
    }

    private fun rejected(
        status: HttpStatus,
        error: String,
        message: String,
    ): ResponseEntity<*> {
        metrics.rejected.increment()
        return error(status, error, message)
    }

    private fun error(
        status: HttpStatus,
        error: String,
        message: String,
        retryAfter: String? = null,
    ): ResponseEntity<*> {
        val builder = ResponseEntity.status(status)
        if (retryAfter != null) {
            builder.header("Retry-After", retryAfter)
        }
        return builder.body(ErrorResponse(error, message))
    }

    private fun dlq(
        rawBody: String,
        stationId: String?,
        reason: String,
        errors: List<String>,
    ) {
        runCatching {
            dlqPublisher.publish(rawBody, stationId, reason, errors)
        }
    }

    private fun JsonNode.text(field: String): String? {
        val node = path(field)
        return if (node.isString) node.asString() else null
    }

    private companion object {
        private const val MAX_REPORTED_ERRORS = 5
        private val ID_PATTERN = Regex("[A-Za-z0-9._:-]{1,64}")
    }
}
