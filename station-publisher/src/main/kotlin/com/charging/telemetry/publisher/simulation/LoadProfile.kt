package com.charging.telemetry.publisher.simulation

import java.time.Instant
import java.time.ZoneOffset
import kotlin.math.PI
import kotlin.math.sin

class LoadProfile(
    private val type: LoadProfileType,
) {
    fun activityFactor(instant: Instant): Double =
        when (type) {
            LoadProfileType.CONSTANT -> 1.0
            LoadProfileType.DAY -> {
                val zoned = instant.atZone(ZoneOffset.UTC)
                val hour = zoned.hour + zoned.minute / 60.0
                val x = ((hour - 6.0) / 12.0).coerceIn(0.0, 1.0) * PI
                0.2 + 0.8 * sin(x)
            }
        }
}
