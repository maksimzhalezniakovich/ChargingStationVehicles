package com.charging.telemetry.audit.service

import com.charging.telemetry.audit.api.AggregatesResponse
import com.charging.telemetry.audit.clickhouse.ClickHouseQueryClient
import com.charging.telemetry.audit.config.AuditProperties
import com.charging.telemetry.audit.config.ClickHouseProperties
import com.charging.telemetry.contracts.TelemetryJson
import org.springframework.stereotype.Service
import java.time.Duration
import java.time.Instant
import java.time.LocalDate
import java.time.ZoneOffset

@Service
class AggregateQueryService(
    private val client: ClickHouseQueryClient,
    private val properties: AuditProperties,
    private val clickHouse: ClickHouseProperties,
) {
    fun find(
        granularity: String?,
        stationId: String?,
        connectorId: String?,
        from: String?,
        to: String?,
        metrics: String?,
        page: Int?,
        size: Int?,
    ): AggregatesResponse {
        val parsedGranularity = Granularity.parse(granularity)
        val range = range(parsedGranularity, from, to)
        val requestedMetrics = parseMetrics(metrics)
        val pageNumber = page ?: 0
        val pageSize = size ?: properties.defaultPageSize
        require(pageNumber >= 0) { "page не может быть отрицательным" }
        require(pageSize in 1..properties.maxPageSize) { "size должен быть от 1 до ${properties.maxPageSize}" }
        requireId(stationId, "station_id")
        requireId(connectorId, "connector_id")

        val offset = pageNumber.toLong() * pageSize
        require(offset < Int.MAX_VALUE) { "page слишком большой" }

        val (sql, params) =
            buildSql(
                granularity = parsedGranularity,
                metrics = requestedMetrics,
                stationId = stationId,
                connectorId = connectorId,
                from = range.first,
                to = range.second,
                format = "JSONEachRow",
                limit = pageSize + 1,
                offset = offset.toInt(),
            )

        val rows = client.query(sql, params)
        val hasMore = rows.size > pageSize
        val items =
            rows.take(pageSize).map { node ->
                TelemetryJson.mapper.convertValue(node, Map::class.java) as Map<String, Any?>
            }

        return AggregatesResponse(
            granularity = parsedGranularity.apiName,
            from = range.first,
            to = range.second,
            metrics = requestedMetrics,
            page = pageNumber,
            size = pageSize,
            hasMore = hasMore,
            items = items,
        )
    }

    fun export(
        granularity: String?,
        stationId: String?,
        connectorId: String?,
        from: String?,
        to: String?,
        metrics: String?,
    ): CsvExport {
        val parsedGranularity = Granularity.parse(granularity)
        val range = range(parsedGranularity, from, to)
        val requestedMetrics = parseMetrics(metrics)
        requireId(stationId, "station_id")
        requireId(connectorId, "connector_id")

        val (sql, params) =
            buildSql(
                granularity = parsedGranularity,
                metrics = requestedMetrics,
                stationId = stationId,
                connectorId = connectorId,
                from = range.first,
                to = range.second,
                format = "CSVWithNames",
                limit = properties.maxExportRows + 1,
                offset = 0,
            )

        return CsvExport(
            sql = sql,
            params = params,
            filename = "aggregates-${parsedGranularity.apiName}-${range.first.toString().replace(":", "")}.csv",
            maxRows = properties.maxExportRows,
        )
    }

    private fun range(
        granularity: Granularity,
        fromValue: String?,
        toValue: String?,
    ): Pair<Instant, Instant> {
        val to = parseInstant(toValue, endOfDay = true) ?: Instant.now()
        val from = parseInstant(fromValue, endOfDay = false) ?: to.minus(Duration.ofDays(properties.defaultRangeDays))
        require(from.isBefore(to)) { "from должен быть раньше to" }

        val rangeDays = Duration.between(from, to).toDays()
        require(rangeDays <= granularity.maxRangeDays) {
            "Для granularity=${granularity.apiName} диапазон не может превышать ${granularity.maxRangeDays} дней"
        }
        return from to to
    }

    private fun parseMetrics(value: String?): List<String> {
        val requested =
            value
                ?.split(',')
                ?.map { it.trim() }
                ?.filter { it.isNotEmpty() }
                ?: DEFAULT_METRICS

        val unknown = requested.filterNot { it in METRIC_EXPRESSIONS }
        require(unknown.isEmpty()) { "Неизвестные метрики: ${unknown.joinToString(", ")}" }
        return requested.distinct()
    }

    private fun parseInstant(
        value: String?,
        endOfDay: Boolean,
    ): Instant? =
        value?.let { raw ->
            runCatching {
                Instant.parse(raw)
            }.recoverCatching {
                val date = LocalDate.parse(raw)
                val effective = if (endOfDay) date.plusDays(1) else date
                effective.atStartOfDay(ZoneOffset.UTC).toInstant()
            }.getOrElse {
                throw IllegalArgumentException("Некорректная дата '$raw': ожидается ISO-8601 instant или дата")
            }
        }

    private fun requireId(
        value: String?,
        name: String,
    ) {
        if (value != null) {
            require(ID_PATTERN.matches(value)) { "$name содержит недопустимые символы" }
        }
    }

    private fun buildSql(
        granularity: Granularity,
        metrics: List<String>,
        stationId: String?,
        connectorId: String?,
        from: Instant,
        to: Instant,
        format: String,
        limit: Int,
        offset: Int,
    ): Pair<String, Map<String, String>> {
        val columns =
            buildList {
                add("t.station_id")
                add("t.connector_id")
                add("formatDateTime(t.${granularity.startColumn}, '%Y-%m-%dT%H:%i:%SZ', 'UTC') AS window_start")
                add("formatDateTime(t.${granularity.endColumn}, '%Y-%m-%dT%H:%i:%SZ', 'UTC') AS window_end")
                metrics.forEach { metric -> add("${METRIC_EXPRESSIONS.getValue(metric)} AS $metric") }
            }

        val conditions =
            mutableListOf(
                "t.${granularity.startColumn} >= fromUnixTimestamp64Milli({from_ms:Int64})",
                "t.${granularity.startColumn} < fromUnixTimestamp64Milli({to_ms:Int64})",
            )
        val params =
            mutableMapOf(
                "from_ms" to from.toEpochMilli().toString(),
                "to_ms" to to.toEpochMilli().toString(),
            )

        if (stationId != null) {
            conditions += "t.station_id = {station:String}"
            params["station"] = stationId
        }
        if (connectorId != null) {
            conditions += "t.connector_id = {connector:String}"
            params["connector"] = connectorId
        }

        val sql =
            buildString {
                append("SELECT ${columns.joinToString(", ")}")
                append(" FROM ${clickHouse.database}.${granularity.table} AS t FINAL")
                append(" WHERE ${conditions.joinToString(" AND ")}")
                append(" ORDER BY t.${granularity.startColumn}, t.station_id, t.connector_id")
                append(" LIMIT $limit OFFSET $offset")
                append(" FORMAT $format")
            }
        return sql to params
    }

    enum class Granularity(
        val apiName: String,
        val table: String,
        val startColumn: String,
        val endColumn: String,
        val maxRangeDays: Long,
    ) {
        HOUR("hour", "agg_hourly", "window_start", "window_end", 31),
        DAY("day", "agg_daily", "window_start", "window_end", 366),
        WEEK("week", "agg_weekly", "period_start", "period_end", 1096),
        MONTH("month", "agg_monthly", "period_start", "period_end", 1096),
        ;

        companion object {
            fun parse(value: String?): Granularity {
                val normalized = value?.lowercase() ?: "day"
                return entries.firstOrNull { it.apiName == normalized }
                    ?: throw IllegalArgumentException("granularity должен быть hour, day, week или month")
            }
        }
    }

    data class CsvExport(
        val sql: String,
        val params: Map<String, String>,
        val filename: String,
        val maxRows: Int,
    )

    private companion object {
        val ID_PATTERN = Regex("[A-Za-z0-9._:-]{1,64}")

        val DEFAULT_METRICS =
            listOf(
                "event_count",
                "voltage_avg_v",
                "voltage_min_v",
                "voltage_max_v",
                "temperature_avg_c",
                "temperature_max_c",
                "energy_kwh_sum",
                "fast_charge_count",
                "session_count",
            )

        val METRIC_EXPRESSIONS =
            linkedMapOf(
                "event_count" to "event_count",
                "voltage_sum_v" to "voltage_sum_v",
                "voltage_count" to "voltage_count",
                "voltage_avg_v" to "if(voltage_count = 0, NULL, voltage_sum_v / voltage_count)",
                "voltage_min_v" to "voltage_min_v",
                "voltage_max_v" to "voltage_max_v",
                "temperature_sum_c" to "temperature_sum_c",
                "temperature_count" to "temperature_count",
                "temperature_avg_c" to "if(temperature_count = 0, NULL, temperature_sum_c / temperature_count)",
                "temperature_max_c" to "temperature_max_c",
                "energy_kwh_sum" to "energy_kwh_sum",
                "fast_charge_count" to "fast_charge_count",
                "session_count" to "length(session_ids)",
                "session_ids" to "session_ids",
            )
    }
}
