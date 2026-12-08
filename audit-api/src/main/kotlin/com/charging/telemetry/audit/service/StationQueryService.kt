package com.charging.telemetry.audit.service

import com.charging.telemetry.audit.api.ConnectorItem
import com.charging.telemetry.audit.api.StationItem
import com.charging.telemetry.audit.api.StationsResponse
import com.charging.telemetry.audit.config.AuditProperties
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.jdbc.core.RowMapper
import org.springframework.stereotype.Service

@Service
class StationQueryService(
    private val jdbcTemplate: JdbcTemplate,
    private val properties: AuditProperties,
) {
    fun find(
        status: String?,
        page: Int?,
        size: Int?,
    ): StationsResponse {
        val pageNumber = page ?: 0
        val pageSize = size ?: properties.defaultPageSize
        require(pageNumber >= 0) { "page не может быть отрицательным" }
        require(pageSize in 1..properties.maxPageSize) { "size должен быть от 1 до ${properties.maxPageSize}" }
        if (status != null) {
            require(status in STATION_STATUSES) { "status должен быть одним из $STATION_STATUSES" }
        }

        val offset = pageNumber.toLong() * pageSize
        require(offset < Int.MAX_VALUE) { "page слишком большой" }

        val conditions = if (status == null) "" else " WHERE s.status = ?"
        val args =
            buildList<Any> {
                if (status != null) add(status)
                add(pageSize + 1)
                add(offset.toInt())
            }
        val rows =
            jdbcTemplate.query(
                "$STATION_SQL$conditions ORDER BY s.station_id LIMIT ? OFFSET ?",
                STATION_ROW_MAPPER,
                *args.toTypedArray(),
            )

        val hasMore = rows.size > pageSize
        val pageRows = rows.take(pageSize)
        val connectors = loadConnectors(pageRows.map { it.stationId })
        val items =
            pageRows.map { row ->
                StationItem(
                    stationId = row.stationId,
                    status = row.status,
                    operatorCode = row.operatorCode,
                    operatorName = row.operatorName,
                    connectors = connectors[row.stationId].orEmpty(),
                )
            }

        return StationsResponse(
            page = pageNumber,
            size = pageSize,
            hasMore = hasMore,
            items = items,
        )
    }

    private fun loadConnectors(stationIds: List<String>): Map<String, List<ConnectorItem>> {
        if (stationIds.isEmpty()) return emptyMap()

        val placeholders = stationIds.joinToString(",") { "?" }
        val rows =
            jdbcTemplate.query(
                """
                SELECT s.station_id, c.connector_id, c.status
                FROM connectors c
                JOIN stations s ON s.id = c.station_id
                WHERE s.station_id IN ($placeholders)
                ORDER BY s.station_id, c.connector_id
                """.trimIndent(),
                { rs, _ -> ConnectorRow(rs.getString(1), rs.getString(2), rs.getString(3)) },
                *stationIds.toTypedArray(),
            )

        return rows
            .groupBy { it.stationId }
            .mapValues { (_, values) -> values.map { ConnectorItem(it.connectorId, it.status) } }
    }

    private data class StationRow(
        val stationId: String,
        val status: String,
        val operatorCode: String,
        val operatorName: String,
    )

    private data class ConnectorRow(
        val stationId: String,
        val connectorId: String,
        val status: String,
    )

    private companion object {
        val STATION_STATUSES = setOf("ACTIVE", "SUSPENDED", "DECOMMISSIONED")

        const val STATION_SQL =
            "SELECT s.station_id, s.status, o.code AS operator_code, o.name AS operator_name " +
                "FROM stations s JOIN operators o ON o.id = s.operator_id"

        val STATION_ROW_MAPPER =
            RowMapper<StationRow> { rs, _ ->
                StationRow(
                    stationId = rs.getString("station_id"),
                    status = rs.getString("status"),
                    operatorCode = rs.getString("operator_code"),
                    operatorName = rs.getString("operator_name"),
                )
            }
    }
}
