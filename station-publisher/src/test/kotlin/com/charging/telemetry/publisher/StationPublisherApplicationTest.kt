package com.charging.telemetry.publisher

import org.junit.jupiter.api.Test
import org.springframework.boot.test.context.SpringBootTest

@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.NONE,
    properties = [
        "publisher.enabled=false",
        "publisher.dlq-path=build/test-publisher-dlq.jsonl",
    ],
)
class StationPublisherApplicationTest {
    @Test
    fun `context loads`() {
    }
}
