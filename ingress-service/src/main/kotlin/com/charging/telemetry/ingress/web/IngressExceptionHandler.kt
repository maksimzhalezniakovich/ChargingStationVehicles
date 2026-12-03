package com.charging.telemetry.ingress.web

import com.charging.telemetry.ingress.ingest.ErrorResponse
import org.slf4j.LoggerFactory
import org.springframework.dao.DataAccessException
import org.springframework.http.HttpStatus
import org.springframework.http.ResponseEntity
import org.springframework.http.converter.HttpMessageNotReadableException
import org.springframework.web.HttpMediaTypeNotSupportedException
import org.springframework.web.bind.annotation.ExceptionHandler
import org.springframework.web.bind.annotation.RestControllerAdvice

@RestControllerAdvice
class IngressExceptionHandler {
    private val log = LoggerFactory.getLogger(javaClass)

    @ExceptionHandler(HttpMediaTypeNotSupportedException::class)
    fun unsupportedMediaType(): ResponseEntity<ErrorResponse> =
        ResponseEntity
            .status(HttpStatus.UNSUPPORTED_MEDIA_TYPE)
            .body(ErrorResponse("unsupported_media_type", "Content-Type must be application/json"))

    @ExceptionHandler(HttpMessageNotReadableException::class)
    fun unreadableBody(): ResponseEntity<ErrorResponse> =
        ResponseEntity
            .status(HttpStatus.BAD_REQUEST)
            .body(ErrorResponse("invalid_body", "request body cannot be read"))

    @ExceptionHandler(DataAccessException::class)
    fun registryUnavailable(error: DataAccessException): ResponseEntity<ErrorResponse> {
        log.warn("Registry database is unavailable", error)
        return ResponseEntity
            .status(HttpStatus.SERVICE_UNAVAILABLE)
            .header("Retry-After", "5")
            .body(ErrorResponse("service_unavailable", "registry is unavailable, retry later"))
    }
}
