plugins {
    id("org.gradle.toolchains.foojay-resolver-convention") version "1.0.0"
}

rootProject.name = "ChargingStationVehicles"

include(
    "contracts",
    "station-publisher",
    "ingress-service",
    "streams-aggregator",
    "clickhouse-loader",
    "audit-api",
)
