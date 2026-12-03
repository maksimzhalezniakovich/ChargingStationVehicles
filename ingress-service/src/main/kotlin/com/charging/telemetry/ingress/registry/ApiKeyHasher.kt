package com.charging.telemetry.ingress.registry

import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.util.HexFormat

object ApiKeyHasher {
    fun hash(value: String): String = hash(value.toByteArray(StandardCharsets.UTF_8))

    fun hash(bytes: ByteArray): String =
        HexFormat
            .of()
            .formatHex(MessageDigest.getInstance("SHA-256").digest(bytes))
}
