package com.charging.telemetry.audit.api

import com.charging.telemetry.audit.config.AuditProperties
import com.github.benmanes.caffeine.cache.Caffeine
import jakarta.servlet.FilterChain
import jakarta.servlet.http.HttpServletRequest
import jakarta.servlet.http.HttpServletResponse
import org.springframework.core.Ordered
import org.springframework.core.annotation.Order
import org.springframework.http.MediaType
import org.springframework.stereotype.Component
import org.springframework.web.filter.OncePerRequestFilter
import java.time.Duration

/**
 * Простой per-client rate limit для Audit API.
 *
 * Защищает дорогие `FINAL`-запросы и CSV-выгрузки от случайного или
 * намеренного шквала. По умолчанию выключен (`audit.rate-limit.requests-per-second=0`)
 * для локального стенда; в production включается переменной окружения.
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE + 10)
class AuditRateLimitFilter(
    private val properties: AuditProperties,
) : OncePerRequestFilter() {
    private val limit = properties.rateLimit
    private val buckets =
        Caffeine
            .newBuilder()
            .expireAfterAccess(Duration.ofMinutes(10))
            .maximumSize(20_000)
            .build<String, TokenBucket>()

    override fun shouldNotFilter(request: HttpServletRequest): Boolean =
        limit.requestsPerSecond <= 0 || !request.requestURI.startsWith("/v1/")

    override fun doFilterInternal(
        request: HttpServletRequest,
        response: HttpServletResponse,
        filterChain: FilterChain,
    ) {
        val now = System.nanoTime()
        val bucket =
            checkNotNull(
                buckets.get(request.remoteAddr) {
                    TokenBucket(limit.requestsPerSecond.toDouble(), limit.burst.toDouble(), now)
                },
            )

        if (!bucket.tryAcquire(now)) {
            response.status = 429
            response.setHeader("Retry-After", "1")
            response.contentType = MediaType.APPLICATION_JSON_VALUE
            response.characterEncoding = Charsets.UTF_8.name()
            response.writer.write("""{"error":"rate_limited","message":"too many requests"}""")
            return
        }

        filterChain.doFilter(request, response)
    }

    private class TokenBucket(
        private val ratePerSecond: Double,
        private val capacity: Double,
        private var lastRefillNanos: Long,
    ) {
        private var tokens: Double = capacity

        @Synchronized
        fun tryAcquire(nowNanos: Long): Boolean {
            val elapsedSeconds = (nowNanos - lastRefillNanos).coerceAtLeast(0) / 1_000_000_000.0
            tokens = (tokens + elapsedSeconds * ratePerSecond).coerceAtMost(capacity)
            lastRefillNanos = nowNanos

            if (tokens < 1.0) return false
            tokens -= 1.0
            return true
        }
    }
}
