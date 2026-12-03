package com.charging.telemetry.ingress.registry

import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.stereotype.Repository
import java.util.Optional
import java.util.UUID

@Repository
class RegistryRepository(
    private val jdbcTemplate: JdbcTemplate,
) {
    fun findApiKeyByHash(keyHash: String): Optional<ApiKeyRecord> {
        val sql =
            """
            SELECT k.operator_id,
                   s.station_id AS bound_station_id,
                   k.status AS key_status,
                   o.status AS operator_status,
                   k.expires_at
            FROM api_keys k
            JOIN operators o ON o.id = k.operator_id
            LEFT JOIN stations s ON s.id = k.station_id
            WHERE k.key_hash = ?
            """.trimIndent()

        val record =
            jdbcTemplate
                .query(
                    sql,
                    { rs, _ ->
                        ApiKeyRecord(
                            operatorId = UUID.fromString(rs.getString("operator_id")),
                            boundStationId = rs.getString("bound_station_id"),
                            status = rs.getString("key_status"),
                            operatorStatus = rs.getString("operator_status"),
                            expiresAt = rs.getTimestamp("expires_at")?.toInstant(),
                        )
                    },
                    keyHash,
                ).firstOrNull()

        return Optional.ofNullable(record)
    }

    fun findStation(stationId: String): Optional<StationRecord> {
        val sql =
            """
            SELECT s.station_id,
                   s.operator_id,
                   s.status AS station_status,
                   c.connector_id,
                   c.status AS connector_status
            FROM stations s
            LEFT JOIN connectors c ON c.station_id = s.id
            WHERE s.station_id = ?
            """.trimIndent()

        val rows =
            jdbcTemplate.query(
                sql,
                { rs, _ ->
                    StationRow(
                        stationId = rs.getString("station_id"),
                        operatorId = UUID.fromString(rs.getString("operator_id")),
                        stationStatus = rs.getString("station_status"),
                        connectorId = rs.getString("connector_id"),
                        connectorStatus = rs.getString("connector_status"),
                    )
                },
                stationId,
            )

        val first = rows.firstOrNull() ?: return Optional.empty()
        return Optional.of(
            StationRecord(
                stationId = first.stationId,
                operatorId = first.operatorId,
                status = first.stationStatus,
                connectors =
                    rows
                        .mapNotNull { row ->
                            row.connectorId?.let { it to row.connectorStatus.orEmpty() }
                        }.toMap(),
            ),
        )
    }

    private data class StationRow(
        val stationId: String,
        val operatorId: UUID,
        val stationStatus: String,
        val connectorId: String?,
        val connectorStatus: String?,
    )
}
