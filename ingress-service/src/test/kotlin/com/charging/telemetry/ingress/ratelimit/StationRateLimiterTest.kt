package com.charging.telemetry.ingress.ratelimit

import com.charging.telemetry.ingress.config.IngressProperties
import kotlin.test.Test
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class StationRateLimiterTest {
    @Test
    fun `allows burst and rejects the next request`() {
        val limiter =
            StationRateLimiter(
                IngressProperties(
                    rateLimit = IngressProperties.RateLimit(requestsPerSecond = 1, burst = 2),
                ),
            )

        assertTrue(limiter.tryAcquire("ST-1"))
        assertTrue(limiter.tryAcquire("ST-1"))
        assertFalse(limiter.tryAcquire("ST-1"))
        assertTrue(limiter.tryAcquire("ST-2"))
    }

    @Test
    fun `refills tokens over time`() {
        val limiter =
            StationRateLimiter(
                IngressProperties(
                    rateLimit = IngressProperties.RateLimit(requestsPerSecond = 1, burst = 1),
                ),
            )

        assertTrue(limiter.tryAcquire("ST-1"))
        assertFalse(limiter.tryAcquire("ST-1"))
        Thread.sleep(1_100)
        assertTrue(limiter.tryAcquire("ST-1"))
    }
}
