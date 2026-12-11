package com.charging.telemetry.audit.api

import com.charging.telemetry.audit.config.AuditProperties
import jakarta.servlet.FilterChain
import org.junit.jupiter.api.Test
import org.springframework.mock.web.MockHttpServletRequest
import org.springframework.mock.web.MockHttpServletResponse
import kotlin.test.assertEquals

class AuditRateLimitFilterTest {
    @Test
    fun `request above burst is rejected with 429`() {
        val filter = filter(requestsPerSecond = 1, burst = 1)

        val first = MockHttpServletResponse()
        filter.doFilter(request(), first, PASS_THROUGH)
        assertEquals(200, first.status)

        val second = MockHttpServletResponse()
        filter.doFilter(request(), second, PASS_THROUGH)
        assertEquals(429, second.status)
        assertEquals("1", second.getHeader("Retry-After"))
    }

    @Test
    fun `disabled rate limit passes requests`() {
        val filter = filter(requestsPerSecond = 0, burst = 1)

        repeat(5) {
            val response = MockHttpServletResponse()
            filter.doFilter(request(), response, PASS_THROUGH)
            assertEquals(200, response.status)
        }
    }

    @Test
    fun `actuator is not limited`() {
        val filter = filter(requestsPerSecond = 1, burst = 1)

        repeat(5) {
            val response = MockHttpServletResponse()
            filter.doFilter(request("/actuator/health"), response, PASS_THROUGH)
            assertEquals(200, response.status)
        }
    }

    private fun filter(
        requestsPerSecond: Int,
        burst: Int,
    ) = AuditRateLimitFilter(
        AuditProperties(
            rateLimit = AuditProperties.RateLimit(requestsPerSecond = requestsPerSecond, burst = burst),
        ),
    )

    private fun request(uri: String = "/v1/aggregates") =
        MockHttpServletRequest("GET", uri).apply { remoteAddr = "10.0.0.1" }

    private companion object {
        val PASS_THROUGH = FilterChain { _, _ -> }
    }
}
