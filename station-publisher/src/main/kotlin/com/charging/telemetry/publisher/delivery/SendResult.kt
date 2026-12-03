package com.charging.telemetry.publisher.delivery

import java.time.Duration

sealed interface SendResult {
    data object Accepted : SendResult

    data class Retryable(
        val delay: Duration?,
        val reason: String,
    ) : SendResult

    data class Permanent(
        val status: Int,
        val body: String,
    ) : SendResult
}
