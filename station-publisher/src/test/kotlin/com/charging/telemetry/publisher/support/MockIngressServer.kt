package com.charging.telemetry.publisher.support

import com.charging.telemetry.contracts.TelemetryJson
import com.charging.telemetry.contracts.model.TelemetryEvent
import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpServer
import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets
import java.time.Instant
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference

class MockIngressServer(
    workerThreads: Int = 32,
) : AutoCloseable {
    private val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
    private val executor = Executors.newFixedThreadPool(workerThreads)
    private val received = ConcurrentLinkedQueue<RecordedRequest>()
    private val acceptedEventIds = ConcurrentHashMap.newKeySet<String>()
    private val responseHandler = AtomicReference<(RecordedRequest) -> MockResponse> { MockResponse(202) }
    private val requestCounter = AtomicInteger()

    val url: String
        get() = "http://127.0.0.1:${server.address.port}"

    init {
        server.createContext("/v1/telemetry", ::handle)
        server.executor = executor
        server.start()
    }

    fun respondWith(handler: (RecordedRequest) -> MockResponse) {
        responseHandler.set(handler)
    }

    fun requests(): List<RecordedRequest> = received.toList()

    fun acceptedIds(): Set<String> = acceptedEventIds.toSet()

    fun requestCount(): Int = requestCounter.get()

    private fun handle(exchange: HttpExchange) {
        val body =
            exchange.requestBody.use {
                String(it.readAllBytes(), StandardCharsets.UTF_8)
            }
        val request =
            RecordedRequest(
                apiKey = exchange.requestHeaders.getFirst("X-API-Key"),
                contentType = exchange.requestHeaders.getFirst("Content-Type"),
                body = body,
                receivedAt = Instant.now(),
                sequence = requestCounter.incrementAndGet(),
            )
        received.add(request)

        val response = responseHandler.get().invoke(request)
        if (response.status == 202) {
            runCatching { TelemetryJson.fromJson<TelemetryEvent>(body).eventId }
                .getOrNull()
                ?.let(acceptedEventIds::add)
        }

        response.headers.forEach { (name, value) -> exchange.responseHeaders.add(name, value) }
        val bytes = response.body.toByteArray(StandardCharsets.UTF_8)
        exchange.sendResponseHeaders(response.status, if (bytes.isEmpty()) -1 else bytes.size.toLong())
        exchange.responseBody.use { it.write(bytes) }
    }

    override fun close() {
        server.stop(0)
        executor.shutdownNow()
    }
}

data class RecordedRequest(
    val apiKey: String?,
    val contentType: String?,
    val body: String,
    val receivedAt: Instant,
    val sequence: Int,
)

data class MockResponse(
    val status: Int,
    val headers: Map<String, String> = emptyMap(),
    val body: String = "",
)
