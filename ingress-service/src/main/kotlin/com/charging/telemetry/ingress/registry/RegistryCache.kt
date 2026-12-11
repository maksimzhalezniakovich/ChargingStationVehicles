package com.charging.telemetry.ingress.registry

import com.charging.telemetry.ingress.config.IngressProperties
import com.github.benmanes.caffeine.cache.Cache
import com.github.benmanes.caffeine.cache.Caffeine
import org.springframework.stereotype.Component
import java.util.Optional

/**
 * Двухуровневый кэш реестра: положительные ответы и короткий негативный кэш.
 *
 * Негативный кэш отделён от основного, чтобы поток случайных неверных ключей
 * не вытеснял из него реальные записи и не генерировал SELECT на каждый повтор.
 */
@Component
class RegistryCache(
    private val repository: RegistryRepository,
    properties: IngressProperties,
) {
    private val settings = properties.cache

    private val apiKeys: Cache<String, Optional<ApiKeyRecord>> =
        Caffeine
            .newBuilder()
            .expireAfterWrite(settings.apiKeyTtl)
            .maximumSize(settings.maxSize)
            .recordStats()
            .build()

    private val stations: Cache<String, Optional<StationRecord>> =
        Caffeine
            .newBuilder()
            .expireAfterWrite(settings.stationTtl)
            .maximumSize(settings.maxSize)
            .recordStats()
            .build()

    /** Ключи/станции, которых нет в реестре; живут недолго и не вытесняют валидные. */
    private val missingApiKeys: Cache<String, Boolean> =
        Caffeine
            .newBuilder()
            .expireAfterWrite(settings.negativeTtl)
            .maximumSize(settings.negativeMaxSize)
            .build()

    private val missingStations: Cache<String, Boolean> =
        Caffeine
            .newBuilder()
            .expireAfterWrite(settings.negativeTtl)
            .maximumSize(settings.negativeMaxSize)
            .build()

    fun apiKey(keyHash: String): Optional<ApiKeyRecord> {
        apiKeys.getIfPresent(keyHash)?.let { return it }
        if (missingApiKeys.getIfPresent(keyHash) != null) return Optional.empty()

        val loaded = repository.findApiKeyByHash(keyHash)
        if (loaded.isPresent) {
            apiKeys.put(keyHash, loaded)
            missingApiKeys.invalidate(keyHash)
        } else {
            missingApiKeys.put(keyHash, true)
        }
        return loaded
    }

    fun station(stationId: String): Optional<StationRecord> {
        stations.getIfPresent(stationId)?.let { return it }
        if (missingStations.getIfPresent(stationId) != null) return Optional.empty()

        val loaded = repository.findStation(stationId)
        if (loaded.isPresent) {
            stations.put(stationId, loaded)
            missingStations.invalidate(stationId)
        } else {
            missingStations.put(stationId, true)
        }
        return loaded
    }

    /** Вызывать после добавления, отзыва или ротации ключа. */
    fun invalidateApiKey(keyHash: String) {
        apiKeys.invalidate(keyHash)
        missingApiKeys.invalidate(keyHash)
    }

    /** Вызывать после изменения статуса станции или коннектора. */
    fun invalidateStation(stationId: String) {
        stations.invalidate(stationId)
        missingStations.invalidate(stationId)
    }

    fun invalidateAll() {
        apiKeys.invalidateAll()
        stations.invalidateAll()
        missingApiKeys.invalidateAll()
        missingStations.invalidateAll()
    }

    fun estimatedSize(): Long = apiKeys.estimatedSize() + stations.estimatedSize()
}
