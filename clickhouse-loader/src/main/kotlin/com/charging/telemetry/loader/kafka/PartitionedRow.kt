package com.charging.telemetry.loader.kafka

/**
 * Разобранная запись вместе с номером партиции.
 *
 * Нужна, чтобы `ingest_audit` считал `inserted_rows` по каждой партиции, а не
 * дублировал общий итог батча во все строки журнала.
 */
internal data class PartitionedRow<T>(
    val partition: Int,
    val row: T,
)
