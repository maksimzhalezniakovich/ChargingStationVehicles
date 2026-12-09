package com.charging.telemetry.publisher.simulation

import com.charging.telemetry.contracts.model.TelemetryEvent
import java.time.Clock
import java.util.Locale
import java.util.Random
import java.util.UUID

class FleetSimulator(
    stationCount: Int,
    connectorsPerStation: Int,
    fastConnectorRatio: Double,
    private val loadProfile: LoadProfile,
    private val clock: Clock,
    randomSeed: Long?,
) {
    private val random = randomSeed?.let(::Random) ?: Random()
    private val stations: List<SimulatedStation> =
        buildList {
            for (stationNumber in 1..stationCount) {
                for (connectorNumber in 1..connectorsPerStation) {
                    add(
                        SimulatedStation(
                            stationId = String.format(Locale.ROOT, "ST-%06d", stationNumber),
                            connectorId = String.format(Locale.ROOT, "CCS-%02d", connectorNumber),
                            fastConnector = random.nextDouble() < fastConnectorRatio,
                            random = random,
                        ),
                    )
                }
            }
        }
    private var cursor = 0

    fun nextEvent(tickSeconds: Double): TelemetryEvent {
        val now = clock.instant()
        val station = stations[cursor]
        cursor = (cursor + 1) % stations.size
        return TelemetryEvent(
            eventId = UUID.randomUUID().toString(),
            stationId = station.stationId,
            connectorId = station.connectorId,
            eventTs = now,
            metrics = station.tick(loadProfile.activityFactor(now), tickSeconds),
        )
    }
}
