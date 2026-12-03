package com.charging.telemetry.publisher.simulation

import com.charging.telemetry.contracts.model.ConnectorState
import com.charging.telemetry.contracts.model.TelemetryMetrics
import java.util.Random
import java.util.UUID
import kotlin.math.round

/**
 * Состояние одной станции с одним коннектором.
 *
 * Класс не потокобезопасен: его вызывает только поток генератора.
 */
class SimulatedStation(
    val stationId: String,
    val connectorId: String,
    private val fastConnector: Boolean,
    private val random: Random,
) {
    private var state: ConnectorState = ConnectorState.AVAILABLE
    private var sessionId: String? = null
    private var energyKwh: Double = 0.0
    private var temperatureC: Double = random.nextDouble(22.0, 30.0)
    private var errorCode: String? = null
    private var targetPowerKw: Double = 0.0

    fun tick(
        activityFactor: Double,
        tickSeconds: Double,
    ): TelemetryMetrics {
        val voltageV = nominalVoltage() * random.nextDouble(0.98, 1.02)
        var powerForEventKw = 0.0
        var finishedSessionId: String? = null
        var finishedEnergyKwh: Double? = null
        var fastChargeDelta: Int? = null

        when (state) {
            ConnectorState.AVAILABLE -> {
                if (random.nextDouble() < START_PROBABILITY * activityFactor) {
                    state = ConnectorState.CHARGING
                    sessionId = UUID.randomUUID().toString()
                    energyKwh = 0.0
                    targetPowerKw =
                        if (fastConnector) {
                            random.nextDouble(50.0, 150.0)
                        } else {
                            random.nextDouble(7.0, 22.0)
                        }
                    temperatureC = maxOf(temperatureC, 30.0)
                } else if (random.nextDouble() < FAULT_PROBABILITY) {
                    state = ConnectorState.FAULTED
                    errorCode = "E-OVERHEAT"
                }
            }

            ConnectorState.CHARGING -> {
                powerForEventKw = targetPowerKw * random.nextDouble(0.9, 1.0)
                energyKwh += powerForEventKw * tickSeconds / 3600.0
                val targetTemperature = (35.0 + powerForEventKw / 4.0).coerceAtMost(65.0)
                temperatureC = smooth(temperatureC, targetTemperature, 0.05)

                if (random.nextDouble() < STOP_PROBABILITY) {
                    finishedSessionId = sessionId
                    finishedEnergyKwh = energyKwh
                    if (fastConnector) {
                        fastChargeDelta = 1
                    }
                    state = ConnectorState.AVAILABLE
                    sessionId = null
                    targetPowerKw = 0.0
                    powerForEventKw = 0.0
                }
            }

            ConnectorState.FAULTED -> {
                temperatureC = smooth(temperatureC, 70.0, 0.02) + random.nextDouble(-0.5, 0.5)
                if (random.nextDouble() < RECOVER_PROBABILITY) {
                    state = ConnectorState.AVAILABLE
                    errorCode = null
                }
            }

            ConnectorState.OCCUPIED -> state = ConnectorState.AVAILABLE

            ConnectorState.OFFLINE -> {
                if (random.nextDouble() < RECOVER_PROBABILITY) {
                    state = ConnectorState.AVAILABLE
                }
            }

            ConnectorState.UNKNOWN -> state = ConnectorState.AVAILABLE
        }

        val currentA = if (state == ConnectorState.CHARGING) powerForEventKw * 1000.0 / voltageV else 0.0
        return when {
            state == ConnectorState.CHARGING ->
                TelemetryMetrics(
                    voltageV = round2(voltageV),
                    currentA = round2(currentA),
                    powerKw = round2(powerForEventKw),
                    temperatureC = round2(temperatureC),
                    energyKwh = round3(energyKwh),
                    state = ConnectorState.CHARGING,
                    sessionId = sessionId,
                )

            finishedSessionId != null ->
                TelemetryMetrics(
                    voltageV = round2(voltageV),
                    currentA = 0.0,
                    powerKw = 0.0,
                    temperatureC = round2(temperatureC),
                    energyKwh = finishedEnergyKwh?.let(::round3),
                    state = ConnectorState.AVAILABLE,
                    sessionId = finishedSessionId,
                    fastChargeCount = fastChargeDelta,
                )

            state == ConnectorState.FAULTED ->
                TelemetryMetrics(
                    voltageV = round2(voltageV),
                    currentA = 0.0,
                    powerKw = 0.0,
                    temperatureC = round2(temperatureC),
                    state = ConnectorState.FAULTED,
                    errorCode = errorCode,
                )

            else ->
                TelemetryMetrics(
                    voltageV = round2(voltageV),
                    currentA = 0.0,
                    powerKw = 0.0,
                    temperatureC = round2(temperatureC),
                    state = ConnectorState.AVAILABLE,
                )
        }
    }

    private fun nominalVoltage(): Double = if (fastConnector) 400.0 else 230.0

    private fun smooth(
        current: Double,
        target: Double,
        factor: Double,
    ): Double = current + (target - current) * factor

    private fun round2(value: Double): Double = round(value * 100.0) / 100.0

    private fun round3(value: Double): Double = round(value * 1000.0) / 1000.0

    private companion object {
        private const val START_PROBABILITY = 0.001
        private const val STOP_PROBABILITY = 1.0 / 1800.0
        private const val FAULT_PROBABILITY = 0.00001
        private const val RECOVER_PROBABILITY = 0.01
    }
}
