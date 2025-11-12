package com.eventdriven.consumer;

import com.eventdriven.event.OrderCreatedEvent;
import com.eventdriven.event.OrderUpdatedEvent;
import com.eventdriven.model.EventLog;
import com.eventdriven.repository.EventLogRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;

@Slf4j
@Component
@RequiredArgsConstructor
public class OrderEventConsumer {

    private final EventLogRepository eventLogRepository;
    private final DeadLetterQueuePublisher dlqPublisher;

    @KafkaListener(
        topics = "${app.kafka.topics.order-events}",
        groupId = "${spring.kafka.consumer.group-id}",
        containerFactory = "kafkaListenerContainerFactory"
    )
    @Transactional
    public void consumeOrderEvents(
            List<ConsumerRecord<String, Object>> records,
            Acknowledgment acknowledgment) {
        
        log.info("Received batch of {} order events", records.size());
        
        try {
            for (ConsumerRecord<String, Object> record : records) {
                processOrderEvent(record);
            }
            
            // Acknowledge all messages in the batch
            acknowledgment.acknowledge();
            log.info("Successfully processed and acknowledged {} order events", records.size());
            
        } catch (Exception e) {
            log.error("Error processing order events batch", e);
            // Don't acknowledge - messages will be redelivered
            throw e;
        }
    }

    private void processOrderEvent(ConsumerRecord<String, Object> record) {
        Object event = record.value();
        
        log.info("Processing order event from partition: {} offset: {}", 
                record.partition(), record.offset());
        
        try {
            if (event instanceof OrderCreatedEvent orderCreated) {
                handleOrderCreated(orderCreated);
            } else if (event instanceof OrderUpdatedEvent orderUpdated) {
                handleOrderUpdated(orderUpdated);
            } else {
                log.warn("Unknown event type: {}", event.getClass().getName());
            }
            
            // Log successful consumption
            logEventConsumption(event, EventLog.EventStatus.CONSUMED, null);
            
        } catch (Exception e) {
            log.error("Failed to process order event", e);
            logEventConsumption(event, EventLog.EventStatus.FAILED, e.getMessage());
            
            // Send to DLQ after max retries
            dlqPublisher.publishToDeadLetterQueue(record, e);
            throw e;
        }
    }

    private void handleOrderCreated(OrderCreatedEvent event) {
        log.info("Handling OrderCreatedEvent: orderId={}, customerId={}, amount={}", 
                event.getOrderId(), event.getCustomerId(), event.getTotalAmount());
        
        // Implement idempotency check
        if (isDuplicateEvent(event.getEventId())) {
            log.warn("Duplicate event detected, skipping: {}", event.getEventId());
            return;
        }
        
        // Business logic for order created
        // Example: Update inventory, send notification, etc.
        
        log.info("OrderCreatedEvent processed successfully: {}", event.getOrderId());
    }

    private void handleOrderUpdated(OrderUpdatedEvent event) {
        log.info("Handling OrderUpdatedEvent: orderId={}, status={} -> {}", 
                event.getOrderId(), event.getPreviousStatus(), event.getNewStatus());
        
        if (isDuplicateEvent(event.getEventId())) {
            log.warn("Duplicate event detected, skipping: {}", event.getEventId());
            return;
        }
        
        // Business logic for order updated
        // Example: Update analytics, trigger workflows, etc.
        
        log.info("OrderUpdatedEvent processed successfully: {}", event.getOrderId());
    }

    private boolean isDuplicateEvent(String eventId) {
        return eventLogRepository.findByEventId(eventId)
                .map(log -> log.getStatus() == EventLog.EventStatus.CONSUMED)
                .orElse(false);
    }

    private void logEventConsumption(Object event, EventLog.EventStatus status, String errorMessage) {
        try {
            String eventId = getEventId(event);
            eventLogRepository.findByEventId(eventId).ifPresent(eventLog -> {
                eventLog.setStatus(status);
                eventLog.setProcessedAt(Instant.now());
                if (errorMessage != null) {
                    eventLog.setErrorMessage(errorMessage);
                    eventLog.setRetryCount(eventLog.getRetryCount() + 1);
                }
                eventLogRepository.save(eventLog);
            });
        } catch (Exception e) {
            log.error("Failed to log event consumption", e);
        }
    }

    private String getEventId(Object event) {
        if (event instanceof OrderCreatedEvent orderCreated) {
            return orderCreated.getEventId();
        } else if (event instanceof OrderUpdatedEvent orderUpdated) {
            return orderUpdated.getEventId();
        }
        return null;
    }
}
