package com.charging.telemetry.ingress.registry

import java.time.Instant
import java.util.UUID

data class ApiKeyRecord(
    val operatorId: UUID,
    /** null — ключ операторский и подходит для всех его станций. */
    val boundStationId: String?,
    val status: String,
    val operatorStatus: String,
    val expiresAt: Instant?,
)

data class StationRecord(
    val stationId: String,
    val operatorId: UUID,
    val status: String,
    /** connector_id -> status. */
    val connectors: Map<String, String>,
)
