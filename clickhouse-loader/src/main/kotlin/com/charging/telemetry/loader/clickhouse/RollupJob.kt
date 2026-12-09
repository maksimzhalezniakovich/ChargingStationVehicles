package com.charging.telemetry.loader.clickhouse

import com.charging.telemetry.loader.config.ClickHouseProperties
import org.slf4j.LoggerFactory
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.stereotype.Component

/**
 * Пересчитывает недельные и месячные роллапы из `agg_daily`.
 *
 * Каждый запуск вставляет полный снимок периода, а не инкремент. Благодаря
 * `ReplacingMergeTree(version)` повторный пересчёт заменяет строку, поэтому
 * replay и поздние исправления не удваивают суммы.
 */
@Component
class RollupJob(
    private val client: ClickHouseClient,
    private val properties: ClickHouseProperties,
) {
    private val log = LoggerFactory.getLogger(javaClass)

    @Scheduled(
        initialDelayString = "\${clickhouse.rollups.initial-delay-ms:30000}",
        fixedDelayString = "\${clickhouse.rollups.interval-ms:300000}",
    )
    fun recompute() {
        if (!properties.rollups.enabled) return

        runCatching { client.execute(weeklySql(properties.rollups.weeklyLookbackDays)) }
            .onFailure { log.warn("Не удалось пересчитать agg_weekly", it) }
        runCatching { client.execute(monthlySql(properties.rollups.monthlyLookbackDays)) }
            .onFailure { log.warn("Не удалось пересчитать agg_monthly", it) }
    }

    internal fun weeklySql(lookbackDays: Int): String =
        """
        INSERT INTO ${properties.database}.agg_weekly
        SELECT
            station_id,
            connector_id,
            toMonday(window_start) AS period_start,
            toMonday(window_start) + INTERVAL 7 DAY AS period_end,
            sum(event_count),
            sum(voltage_sum_v),
            sum(voltage_count),
            min(voltage_min_v),
            max(voltage_max_v),
            sum(temperature_sum_c),
            sum(temperature_count),
            max(temperature_max_c),
            sum(energy_kwh_sum),
            sum(fast_charge_count),
            arrayDistinct(flatten(groupArray(session_ids))),
            toUInt64(toUnixTimestamp64Milli(now64(3)))
        FROM ${properties.database}.agg_daily FINAL
        WHERE window_start >= toMonday(now() - INTERVAL $lookbackDays DAY)
        GROUP BY station_id, connector_id, period_start
        """.trimIndent()

    internal fun monthlySql(lookbackDays: Int): String =
        """
        INSERT INTO ${properties.database}.agg_monthly
        SELECT
            station_id,
            connector_id,
            toStartOfMonth(window_start) AS period_start,
            toStartOfMonth(window_start) + INTERVAL 1 MONTH AS period_end,
            sum(event_count),
            sum(voltage_sum_v),
            sum(voltage_count),
            min(voltage_min_v),
            max(voltage_max_v),
            sum(temperature_sum_c),
            sum(temperature_count),
            max(temperature_max_c),
            sum(energy_kwh_sum),
            sum(fast_charge_count),
            arrayDistinct(flatten(groupArray(session_ids))),
            toUInt64(toUnixTimestamp64Milli(now64(3)))
        FROM ${properties.database}.agg_daily FINAL
        WHERE window_start >= toStartOfMonth(now() - INTERVAL $lookbackDays DAY)
        GROUP BY station_id, connector_id, period_start
        """.trimIndent()
}
