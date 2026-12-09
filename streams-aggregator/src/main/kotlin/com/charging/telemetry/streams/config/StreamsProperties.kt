package com.charging.telemetry.streams.config

import org.springframework.boot.context.properties.ConfigurationProperties
import java.time.Duration

/**
 * Настройки топологии агрегации.
 *
 * Окна и grace period задаются здесь, чтобы один и тот же код использовался
 * в приложении и в тестах с укороченными интервалами.
 */
@ConfigurationProperties(prefix = "streams")
data class StreamsProperties(
    val rawTopic: String = "telemetry.raw",
    val hourlyTopic: String = "telemetry.agg.hourly",
    val dailyTopic: String = "telemetry.agg.daily",
    /** Сколько хранить event_id для дедупликации. */
    val dedupeRetention: Duration = Duration.ofHours(24),
    /**
     * Размер бакета ключа дедупликации: ключ — (event_id, floor(event_ts, dedupeWindow)).
     * Влияет и на раскладку состояния, и на то, в каком окне ищется дубликат.
     */
    val dedupeWindow: Duration = Duration.ofHours(1),
    /** Насколько event_ts может опережать текущее время; защита от скачка stream time. */
    val maxFutureSkew: Duration = Duration.ofMinutes(5),
    /** Размер tumbling-окна часового агрегата. */
    val windowSize: Duration = Duration.ofHours(1),
    /** Насколько окно остаётся открытым для поздних событий. */
    val grace: Duration = Duration.ofHours(1),
    /**
     * Grace суточного окна. Должен быть не меньше grace часового окна,
     * иначе последний час суток не успеет попасть в роллап.
     */
    val dailyGrace: Duration = grace.plus(Duration.ofHours(1)),
    /** Максимум записей в suppress-буфере: ограничивает память при остановке потока. */
    val suppressMaxRecords: Long = 1_000_000,
    val aggregatePartitions: Int = 12,
    val hourlyRetention: Duration = Duration.ofDays(14),
    val dailyRetention: Duration = Duration.ofDays(30),
    val replicationFactor: Int = 1,
    val minInSyncReplicas: Int = 1,
    val compressionType: String = "zstd",
)
