package com.charging.telemetry.audit.observability

import jakarta.servlet.FilterChain
import jakarta.servlet.http.HttpServletRequest
import jakarta.servlet.http.HttpServletResponse
import org.slf4j.LoggerFactory
import org.springframework.core.Ordered
import org.springframework.core.annotation.Order
import org.springframework.stereotype.Component
import org.springframework.web.filter.OncePerRequestFilter
import java.util.concurrent.TimeUnit

/**
 * Журнал доступа к Audit API. Пишет каждый запрос к /v1:
 * метод, путь, query, статус, длительность и удалённый адрес.
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
class AuditAccessLogFilter : OncePerRequestFilter() {
    private val log = LoggerFactory.getLogger(javaClass)

    override fun shouldNotFilter(request: HttpServletRequest): Boolean = !request.requestURI.startsWith("/v1/")

    override fun doFilterInternal(
        request: HttpServletRequest,
        response: HttpServletResponse,
        filterChain: FilterChain,
    ) {
        val startedAt = System.nanoTime()
        try {
            filterChain.doFilter(request, response)
        } finally {
            val durationMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAt)
            log.info(
                "audit request method={} path={} query={} status={} duration_ms={} remote={}",
                request.method,
                request.requestURI,
                request.queryString ?: "-",
                response.status,
                durationMs,
                request.remoteAddr,
            )
        }
    }
}
