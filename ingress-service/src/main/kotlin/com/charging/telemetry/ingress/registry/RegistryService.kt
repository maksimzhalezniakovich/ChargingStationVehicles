package com.charging.telemetry.ingress.registry

import org.springframework.stereotype.Service
import java.time.Clock

@Service
class RegistryService(
    private val cache: RegistryCache,
    private val clock: Clock,
) {
    fun authenticate(apiKey: String?): ApiKeyRecord? {
        if (apiKey.isNullOrBlank()) return null

        val keyHash = ApiKeyHasher.hash(apiKey)
        val record = cache.apiKey(keyHash).orElse(null) ?: return null
        if (record.status != "ACTIVE" || record.operatorStatus != "ACTIVE") return null
        if (record.expiresAt != null && !record.expiresAt.isAfter(clock.instant())) return null
        return record
    }

    fun authorize(
        key: ApiKeyRecord,
        stationId: String,
        connectorId: String,
    ): Boolean {
        val station = cache.station(stationId).orElse(null) ?: return false
        if (station.status != "ACTIVE") return false
        if (station.operatorId != key.operatorId) return false
        if (key.boundStationId != null && key.boundStationId != stationId) return false
        return station.connectors[connectorId] == "ACTIVE"
    }

    fun invalidateApiKey(apiKey: String) {
        cache.invalidateApiKey(ApiKeyHasher.hash(apiKey))
    }

    fun invalidateStation(stationId: String) {
        cache.invalidateStation(stationId)
    }
}
