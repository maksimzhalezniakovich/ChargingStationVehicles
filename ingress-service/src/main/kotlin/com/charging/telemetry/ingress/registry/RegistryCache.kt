package com.charging.telemetry.ingress.registry

import com.charging.telemetry.ingress.config.IngressProperties
import com.github.benmanes.caffeine.cache.Cache
import com.github.benmanes.caffeine.cache.Caffeine
import org.springframework.stereotype.Component
import java.util.Optional

@Component
class RegistryCache(
    private val repository: RegistryRepository,
    properties: IngressProperties,
) {
    private val apiKeys: Cache<String, Optional<ApiKeyRecord>> =
        Caffeine
            .newBuilder()
            .expireAfterWrite(properties.cache.apiKeyTtl)
            .maximumSize(properties.cache.maxSize)
            .recordStats()
            .build()

    private val stations: Cache<String, Optional<StationRecord>> =
        Caffeine
            .newBuilder()
            .expireAfterWrite(properties.cache.stationTtl)
            .maximumSize(properties.cache.maxSize)
            .recordStats()
            .build()

    fun apiKey(keyHash: String): Optional<ApiKeyRecord> = apiKeys.get(keyHash) { repository.findApiKeyByHash(it) }

    fun station(stationId: String): Optional<StationRecord> = stations.get(stationId) { repository.findStation(it) }

    /** Вызывать после добавления, отзыва или ротации ключа. */
    fun invalidateApiKey(keyHash: String) {
        apiKeys.invalidate(keyHash)
    }

    /** Вызывать после изменения статуса станции или коннектора. */
    fun invalidateStation(stationId: String) {
        stations.invalidate(stationId)
    }

    fun invalidateAll() {
        apiKeys.invalidateAll()
        stations.invalidateAll()
    }

    fun estimatedSize(): Long = apiKeys.estimatedSize() + stations.estimatedSize()
}
