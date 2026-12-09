package com.charging.telemetry.ingress.web

import com.charging.telemetry.ingress.config.IngressProperties
import jakarta.servlet.FilterChain
import jakarta.servlet.ReadListener
import jakarta.servlet.ServletInputStream
import jakarta.servlet.http.HttpServletRequest
import jakarta.servlet.http.HttpServletRequestWrapper
import jakarta.servlet.http.HttpServletResponse
import org.springframework.http.MediaType
import org.springframework.stereotype.Component
import org.springframework.web.filter.OncePerRequestFilter
import java.io.BufferedReader
import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.io.InputStreamReader
import java.nio.charset.Charset

/**
 * Ограничивает тело запроса до чтения Spring MVC.
 *
 * `Content-Length` проверяется сразу; для chunked-запросов тело читается не более
 * чем `max-body-bytes` (плюс один буфер) и кэшируется. Так гигантское тело
 * не попадает целиком в heap и не обходит лимит.
 */
@Component
class RequestBodyLimitFilter(
    private val properties: IngressProperties,
) : OncePerRequestFilter() {
    override fun shouldNotFilter(request: HttpServletRequest): Boolean = request.requestURI != TELEMETRY_PATH

    override fun doFilterInternal(
        request: HttpServletRequest,
        response: HttpServletResponse,
        filterChain: FilterChain,
    ) {
        if (request.contentLengthLong > properties.maxBodyBytes) {
            reject(response)
            return
        }

        val body = readBounded(request)
        if (body == null) {
            reject(response)
            return
        }

        filterChain.doFilter(CachedBodyRequest(request, body), response)
    }

    private fun readBounded(request: HttpServletRequest): ByteArray? {
        val limit = properties.maxBodyBytes
        val output = ByteArrayOutputStream(minOf(limit, INITIAL_BUFFER_BYTES).toInt())
        val buffer = ByteArray(BUFFER_BYTES)
        var total = 0L
        request.inputStream.use { input ->
            while (true) {
                val read = input.read(buffer)
                if (read < 0) break
                total += read
                if (total > limit) return null
                output.write(buffer, 0, read)
            }
        }
        return output.toByteArray()
    }

    private fun reject(response: HttpServletResponse) {
        response.status = HttpServletResponse.SC_REQUEST_ENTITY_TOO_LARGE
        response.contentType = MediaType.APPLICATION_JSON_VALUE
        response.characterEncoding = Charsets.UTF_8.name()
        response.writer.write(
            """{"error":"payload_too_large","message":"request body exceeds limit"}""",
        )
    }

    private class CachedBodyRequest(
        request: HttpServletRequest,
        private val body: ByteArray,
    ) : HttpServletRequestWrapper(request) {
        override fun getInputStream(): ServletInputStream {
            val input = ByteArrayInputStream(body)
            return object : ServletInputStream() {
                override fun read(): Int = input.read()

                override fun read(
                    b: ByteArray,
                    off: Int,
                    len: Int,
                ): Int = input.read(b, off, len)

                override fun isFinished(): Boolean = input.available() == 0

                override fun isReady(): Boolean = true

                override fun setReadListener(readListener: ReadListener?) = Unit
            }
        }

        override fun getReader(): BufferedReader {
            val charset = characterEncoding?.let(Charset::forName) ?: Charsets.UTF_8
            return BufferedReader(InputStreamReader(ByteArrayInputStream(body), charset))
        }

        override fun getContentLength(): Int = body.size

        override fun getContentLengthLong(): Long = body.size.toLong()
    }

    private companion object {
        const val TELEMETRY_PATH = "/v1/telemetry"
        const val INITIAL_BUFFER_BYTES = 8192L
        const val BUFFER_BYTES = 8192
    }
}
