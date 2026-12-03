package com.charging.telemetry.ingress.ratelimit

import com.charging.telemetry.ingress.config.IngressProperties
import com.github.benmanes.caffeine.cache.Caffeine
import org.springframework.stereotype.Component
import java.time.Duration

@Component
class StationRateLimiter(
    properties: IngressProperties,
) {
    private val ratePerSecond = properties.rateLimit.requestsPerSecond.toDouble()
    private val burst = properties.rateLimit.burst.toDouble()

    private val buckets =
        Caffeine
            .newBuilder()
            .expireAfterAccess(Duration.ofMinutes(10))
            .maximumSize(20_000)
            .build<String, TokenBucket>()

    fun tryAcquire(stationId: String): Boolean {
        val now = System.nanoTime()
        val bucket =
            checkNotNull(
                buckets.get(stationId) {
                    TokenBucket(ratePerSecond, burst, now)
                },
            )
        return bucket.tryAcquire(now)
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
