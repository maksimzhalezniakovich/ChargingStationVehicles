package com.charging.telemetry.audit.api

import com.charging.telemetry.audit.clickhouse.ClickHouseQueryClient
import com.charging.telemetry.audit.service.AggregateQueryService
import com.charging.telemetry.audit.service.StationQueryService
import io.swagger.v3.oas.annotations.Operation
import io.swagger.v3.oas.annotations.Parameter
import io.swagger.v3.oas.annotations.tags.Tag
import org.springframework.http.HttpHeaders
import org.springframework.http.MediaType
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RequestParam
import org.springframework.web.bind.annotation.RestController
import org.springframework.web.servlet.mvc.method.annotation.StreamingResponseBody

@RestController
@RequestMapping("/v1")
@Tag(name = "Audit", description = "Read-only доступ к агрегатам и реестру станций")
class AuditController(
    private val aggregateQueryService: AggregateQueryService,
    private val stationQueryService: StationQueryService,
    private val clickHouseClient: ClickHouseQueryClient,
) {
    @GetMapping("/aggregates")
    @Operation(summary = "Агрегаты по станциям и коннекторам за период")
    fun aggregates(
        @Parameter(description = "hour, day, week или month")
        @RequestParam(required = false) granularity: String?,
        @RequestParam(name = "station_id", required = false) stationId: String?,
        @RequestParam(name = "connector_id", required = false) connectorId: String?,
        @Parameter(description = "ISO-8601 instant или дата, включительно")
        @RequestParam(required = false) from: String?,
        @Parameter(description = "ISO-8601 instant или дата; дата трактуется как начало следующих суток")
        @RequestParam(required = false) to: String?,
        @Parameter(description = "Список метрик через запятую")
        @RequestParam(required = false) metrics: String?,
        @RequestParam(required = false) page: Int?,
        @RequestParam(required = false) size: Int?,
    ): AggregatesResponse =
        aggregateQueryService.find(
            granularity = granularity,
            stationId = stationId,
            connectorId = connectorId,
            from = from,
            to = to,
            metrics = metrics,
            page = page,
            size = size,
        )

    @GetMapping("/aggregates/export.csv", produces = ["text/csv"])
    @Operation(summary = "CSV-выгрузка агрегатов с теми же фильтрами")
    fun exportCsv(
        @RequestParam(required = false) granularity: String?,
        @RequestParam(name = "station_id", required = false) stationId: String?,
        @RequestParam(name = "connector_id", required = false) connectorId: String?,
        @RequestParam(required = false) from: String?,
        @RequestParam(required = false) to: String?,
        @RequestParam(required = false) metrics: String?,
    ): ResponseEntity<StreamingResponseBody> {
        val export =
            aggregateQueryService.export(
                granularity = granularity,
                stationId = stationId,
                connectorId = connectorId,
                from = from,
                to = to,
                metrics = metrics,
            )
        val body =
            StreamingResponseBody { output ->
                clickHouseClient.stream(export.sql, export.params).bufferedReader().use { reader ->
                    val writer = output.writer(Charsets.UTF_8)
                    val header = reader.readLine()
                    if (header != null) {
                        writer.write(header)
                        writer.write("\n")
                    }

                    var rows = 0
                    var line = reader.readLine()
                    var truncated = false
                    while (line != null) {
                        if (rows >= export.maxRows) {
                            truncated = true
                            break
                        }
                        writer.write(line)
                        writer.write("\n")
                        rows++
                        line = reader.readLine()
                    }
                    if (truncated) {
                        writer.write("# WARNING: export truncated at ${export.maxRows} rows\n")
                    }
                    writer.flush()
                }
            }

        return ResponseEntity
            .ok()
            .header(HttpHeaders.CONTENT_DISPOSITION, "attachment; filename=\"${export.filename}\"")
            .contentType(MediaType.parseMediaType("text/csv; charset=utf-8"))
            .body(body)
    }

    @GetMapping("/stations")
    @Operation(summary = "Справочник станций и коннекторов из реестра")
    fun stations(
        @Parameter(description = "ACTIVE, SUSPENDED или DECOMMISSIONED")
        @RequestParam(required = false) status: String?,
        @RequestParam(required = false) page: Int?,
        @RequestParam(required = false) size: Int?,
    ): StationsResponse =
        stationQueryService.find(
            status = status,
            page = page,
            size = size,
        )
}
