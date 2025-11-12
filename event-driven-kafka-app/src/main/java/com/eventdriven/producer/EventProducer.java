package com.eventdriven.producer;

import com.eventdriven.event.BaseEvent;
import com.eventdriven.model.EventLog;
import com.eventdriven.repository.EventLogRepository;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import io.github.resilience4j.retry.annotation.Retry;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.concurrent.CompletableFuture;

@Slf4j
@Service
@RequiredArgsConstructor
public class EventProducer {

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final EventLogRepository eventLogRepository;
    private final ObjectMapper objectMapper;

    @Transactional
    @CircuitBreaker(name = "eventProducer", fallbackMethod = "publishEventFallback")
    @Retry(name = "eventProducer")
    public CompletableFuture<SendResult<String, Object>> publishEvent(
            String topic, String key, BaseEvent event) {
        
        log.info("Publishing event: {} to topic: {} with key: {}", 
                event.getEventType(), topic, key);
        
        // Save event to database for audit trail and idempotency
        EventLog eventLog = createEventLog(event, topic, key);
        
        try {
            eventLog.setPayload(objectMapper.writeValueAsString(event));
        } catch (JsonProcessingException e) {
            log.error("Failed to serialize event", e);
            eventLog.setStatus(EventLog.EventStatus.FAILED);
            eventLog.setErrorMessage(e.getMessage());
            eventLogRepository.save(eventLog);
            throw new RuntimeException("Event serialization failed", e);
        }
        
        eventLog.setStatus(EventLog.EventStatus.PENDING);
        eventLogRepository.save(eventLog);
        
        // Publish to Kafka
        CompletableFuture<SendResult<String, Object>> future = 
            kafkaTemplate.send(topic, key, event);
        
        future.whenComplete((result, ex) -> {
            if (ex == null) {
                log.info("Event published successfully: {} to partition: {} with offset: {}",
                        event.getEventId(),
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
                
                updateEventLogSuccess(eventLog);
            } else {
                log.error("Failed to publish event: {}", event.getEventId(), ex);
                updateEventLogFailure(eventLog, ex.getMessage());
            }
        });
        
        return future;
    }

    @Transactional
    public CompletableFuture<SendResult<String, Object>> publishEventWithPartition(
            String topic, Integer partition, String key, BaseEvent event) {
        
        log.info("Publishing event: {} to topic: {} partition: {} with key: {}", 
                event.getEventType(), topic, partition, key);
        
        EventLog eventLog = createEventLog(event, topic, key);
        
        try {
            eventLog.setPayload(objectMapper.writeValueAsString(event));
        } catch (JsonProcessingException e) {
            log.error("Failed to serialize event", e);
            eventLog.setStatus(EventLog.EventStatus.FAILED);
            eventLog.setErrorMessage(e.getMessage());
            eventLogRepository.save(eventLog);
            throw new RuntimeException("Event serialization failed", e);
        }
        
        eventLog.setStatus(EventLog.EventStatus.PENDING);
        eventLogRepository.save(eventLog);
        
        CompletableFuture<SendResult<String, Object>> future = 
            kafkaTemplate.send(topic, partition, key, event);
        
        future.whenComplete((result, ex) -> {
            if (ex == null) {
                log.info("Event published successfully: {} to partition: {} with offset: {}",
                        event.getEventId(),
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
                
                updateEventLogSuccess(eventLog);
            } else {
                log.error("Failed to publish event: {}", event.getEventId(), ex);
                updateEventLogFailure(eventLog, ex.getMessage());
            }
        });
        
        return future;
    }

    private EventLog createEventLog(BaseEvent event, String topic, String key) {
        EventLog eventLog = new EventLog();
        eventLog.setEventId(event.getEventId());
        eventLog.setEventType(event.getEventType());
        eventLog.setCorrelationId(event.getCorrelationId());
        eventLog.setTopic(topic);
        eventLog.setPartitionKey(key);
        eventLog.setRetryCount(0);
        return eventLog;
    }

    @Transactional
    protected void updateEventLogSuccess(EventLog eventLog) {
        eventLog.setStatus(EventLog.EventStatus.PUBLISHED);
        eventLog.setProcessedAt(Instant.now());
        eventLogRepository.save(eventLog);
    }

    @Transactional
    protected void updateEventLogFailure(EventLog eventLog, String errorMessage) {
        eventLog.setStatus(EventLog.EventStatus.FAILED);
        eventLog.setErrorMessage(errorMessage);
        eventLog.setRetryCount(eventLog.getRetryCount() + 1);
        eventLogRepository.save(eventLog);
    }

    // Fallback method for circuit breaker
    public CompletableFuture<SendResult<String, Object>> publishEventFallback(
            String topic, String key, BaseEvent event, Exception ex) {
        
        log.error("Circuit breaker activated. Failed to publish event: {} to topic: {}", 
                event.getEventId(), topic, ex);
        
        CompletableFuture<SendResult<String, Object>> future = new CompletableFuture<>();
        future.completeExceptionally(
            new RuntimeException("Event publishing circuit breaker activated", ex));
        
        return future;
    }
}
