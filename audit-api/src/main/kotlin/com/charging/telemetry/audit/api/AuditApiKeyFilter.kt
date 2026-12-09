package com.charging.telemetry.audit.api

import com.charging.telemetry.audit.config.AuditProperties
import jakarta.servlet.FilterChain
import jakarta.servlet.http.HttpServletRequest
import jakarta.servlet.http.HttpServletResponse
import org.springframework.core.Ordered
import org.springframework.core.annotation.Order
import org.springframework.http.MediaType
import org.springframework.stereotype.Component
import org.springframework.web.filter.OncePerRequestFilter
import java.security.MessageDigest

/**
 * Опциональная аутентификация Audit API по API-ключу.
 *
 * Если `audit.api-key` пуст (локальный стенд), фильтр пропускает запросы.
 * Если ключ задан, все запросы к `/v1` требуют его в `X-API-Key`.
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
class AuditApiKeyFilter(
    private val properties: AuditProperties,
) : OncePerRequestFilter() {
    override fun shouldNotFilter(request: HttpServletRequest): Boolean =
        properties.apiKey.isBlank() || !request.requestURI.startsWith("/v1/")

    override fun doFilterInternal(
        request: HttpServletRequest,
        response: HttpServletResponse,
        filterChain: FilterChain,
    ) {
        val provided = request.getHeader(API_KEY_HEADER)
        if (!matches(provided)) {
            response.status = HttpServletResponse.SC_UNAUTHORIZED
            response.contentType = MediaType.APPLICATION_JSON_VALUE
            response.characterEncoding = Charsets.UTF_8.name()
            response.writer.write("""{"error":"unauthorized","message":"missing or invalid API key"}""")
            return
        }
        filterChain.doFilter(request, response)
    }

    /** Сравнение постоянного времени: обычный `!=` утекает длину совпавшего префикса. */
    private fun matches(provided: String?): Boolean =
        provided != null &&
            MessageDigest.isEqual(
                provided.toByteArray(Charsets.UTF_8),
                properties.apiKey.toByteArray(Charsets.UTF_8),
            )

    private companion object {
        const val API_KEY_HEADER = "X-API-Key"
    }
}
