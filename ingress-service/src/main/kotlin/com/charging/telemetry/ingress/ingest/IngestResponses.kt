package com.charging.telemetry.ingress.ingest

import com.fasterxml.jackson.annotation.JsonProperty

data class IngestAccepted(
    val status: String = "accepted",
    @JsonProperty("event_id")
    val eventId: String,
)

data class ErrorResponse(
    val error: String,
    val message: String,
)
