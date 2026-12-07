package com.charging.telemetry.audit.api

import com.charging.telemetry.audit.clickhouse.ClickHouseQueryException
import org.slf4j.LoggerFactory
import org.springframework.http.HttpStatus
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.ExceptionHandler
import org.springframework.web.bind.annotation.RestControllerAdvice

@RestControllerAdvice
class AuditExceptionHandler {
    private val log = LoggerFactory.getLogger(javaClass)

    @ExceptionHandler(IllegalArgumentException::class)
    fun badRequest(error: IllegalArgumentException): ResponseEntity<ApiError> =
        ResponseEntity
            .status(HttpStatus.BAD_REQUEST)
            .body(ApiError("bad_request", error.message.orEmpty()))

    @ExceptionHandler(ClickHouseQueryException::class)
    fun clickHouseUnavailable(error: ClickHouseQueryException): ResponseEntity<ApiError> {
        log.warn("ClickHouse не ответил на запрос аудита: {}", error.message)
        return ResponseEntity
            .status(HttpStatus.BAD_GATEWAY)
            .body(ApiError("clickhouse_unavailable", "Не удалось выполнить запрос к ClickHouse"))
    }
}
