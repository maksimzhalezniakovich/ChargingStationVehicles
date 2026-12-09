package com.charging.telemetry.ingress.ingest

import com.charging.telemetry.ingress.config.IngressProperties
import jakarta.servlet.http.HttpServletRequest
import org.springframework.http.MediaType
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RestController

@RestController
class TelemetryController(
    private val ingestionService: TelemetryIngestionService,
    private val properties: IngressProperties,
) {
    @PostMapping("/v1/telemetry", consumes = [MediaType.APPLICATION_JSON_VALUE])
    fun ingest(
        request: HttpServletRequest,
        // Байты, а не String: payload_hash должен считаться от исходного тела,
        // а не от повторно закодированной строки.
        @RequestBody body: ByteArray,
    ): ResponseEntity<*> = ingestionService.ingest(request.getHeader(properties.apiKeyHeader), body)
}
