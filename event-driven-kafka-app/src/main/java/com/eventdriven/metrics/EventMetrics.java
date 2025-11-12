package com.eventdriven.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

@Component
@RequiredArgsConstructor
public class EventMetrics {

    private final MeterRegistry meterRegistry;

    public void recordEventPublished(String eventType, String topic) {
        Counter.builder("events.published")
                .tag("event_type", eventType)
                .tag("topic", topic)
                .description("Total number of events published")
                .register(meterRegistry)
                .increment();
    }

    public void recordEventConsumed(String eventType, String topic) {
        Counter.builder("events.consumed")
                .tag("event_type", eventType)
                .tag("topic", topic)
                .description("Total number of events consumed")
                .register(meterRegistry)
                .increment();
    }

    public void recordEventFailed(String eventType, String topic, String errorType) {
        Counter.builder("events.failed")
                .tag("event_type", eventType)
                .tag("topic", topic)
                .tag("error_type", errorType)
                .description("Total number of failed events")
                .register(meterRegistry)
                .increment();
    }

    public void recordEventProcessingTime(String eventType, long durationMs) {
        Timer.builder("events.processing.time")
                .tag("event_type", eventType)
                .description("Event processing time")
                .register(meterRegistry)
                .record(durationMs, TimeUnit.MILLISECONDS);
    }

    public void recordDeadLetterQueue(String eventType, String originalTopic) {
        Counter.builder("events.dlq")
                .tag("event_type", eventType)
                .tag("original_topic", originalTopic)
                .description("Total number of events sent to DLQ")
                .register(meterRegistry)
                .increment();
    }

    public void recordRetry(String eventType, int retryCount) {
        Counter.builder("events.retry")
                .tag("event_type", eventType)
                .tag("retry_count", String.valueOf(retryCount))
                .description("Total number of event retries")
                .register(meterRegistry)
                .increment();
    }
}
