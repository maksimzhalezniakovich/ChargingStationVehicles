package com.charging.telemetry.audit.api

import java.time.Instant

data class AggregatesResponse(
    val granularity: String,
    val from: Instant,
    val to: Instant,
    val metrics: List<String>,
    val page: Int,
    val size: Int,
    val hasMore: Boolean,
    val items: List<Map<String, Any?>>,
)

data class StationsResponse(
    val page: Int,
    val size: Int,
    val hasMore: Boolean,
    val items: List<StationItem>,
)

data class StationItem(
    val stationId: String,
    val status: String,
    val operatorCode: String,
    val operatorName: String,
    val connectors: List<ConnectorItem>,
)

data class ConnectorItem(
    val connectorId: String,
    val status: String,
)

data class ApiError(
    val error: String,
    val message: String,
)
