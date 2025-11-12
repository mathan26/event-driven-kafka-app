package com.eventdriven.consumer;

import com.eventdriven.event.NotificationEvent;
import com.eventdriven.event.PaymentProcessedEvent;
import com.eventdriven.model.EventLog;
import com.eventdriven.producer.EventProducer;
import com.eventdriven.repository.EventLogRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

@Slf4j
@Component
@RequiredArgsConstructor
public class PaymentEventConsumer {

    private final EventLogRepository eventLogRepository;
    private final EventProducer eventProducer;
    private final DeadLetterQueuePublisher dlqPublisher;

    @Value("${app.kafka.topics.notification-events}")
    private String notificationEventsTopic;

    @KafkaListener(
        topics = "${app.kafka.topics.payment-events}",
        groupId = "${spring.kafka.consumer.group-id}",
        containerFactory = "singleRecordKafkaListenerContainerFactory"
    )
    @Transactional
    public void consumePaymentEvent(
            ConsumerRecord<String, PaymentProcessedEvent> record,
            Acknowledgment acknowledgment) {
        
        PaymentProcessedEvent event = record.value();
        
        log.info("Processing payment event: paymentId={}, orderId={}, status={}", 
                event.getPaymentId(), event.getOrderId(), event.getStatus());
        
        try {
            // Idempotency check
            if (isDuplicateEvent(event.getEventId())) {
                log.warn("Duplicate payment event detected, skipping: {}", event.getEventId());
                acknowledgment.acknowledge();
                return;
            }
            
            // Process payment event
            handlePaymentProcessed(event);
            
            // Log successful consumption
            logEventConsumption(event.getEventId(), EventLog.EventStatus.CONSUMED, null);
            
            // Acknowledge the message
            acknowledgment.acknowledge();
            
            log.info("Payment event processed successfully: {}", event.getPaymentId());
            
        } catch (Exception e) {
            log.error("Failed to process payment event: {}", event.getPaymentId(), e);
            logEventConsumption(event.getEventId(), EventLog.EventStatus.FAILED, e.getMessage());
            
            // Send to DLQ
            dlqPublisher.publishToDeadLetterQueue(record, e);
            
            // Acknowledge to prevent infinite retry
            acknowledgment.acknowledge();
        }
    }

    private void handlePaymentProcessed(PaymentProcessedEvent event) {
        log.info("Handling payment processed: paymentId={}, amount={}, status={}", 
                event.getPaymentId(), event.getAmount(), event.getStatus());
        
        // Business logic
        if ("SUCCESS".equals(event.getStatus())) {
            // Send notification to customer
            sendPaymentNotification(event);
            
            // Update order status
            // Trigger fulfillment process
            
        } else if ("FAILED".equals(event.getStatus())) {
            // Handle payment failure
            // Send failure notification
            sendPaymentFailureNotification(event);
        }
    }

    private void sendPaymentNotification(PaymentProcessedEvent event) {
        Map<String, String> metadata = new HashMap<>();
        metadata.put("paymentId", event.getPaymentId());
        metadata.put("orderId", event.getOrderId());
        metadata.put("amount", event.getAmount().toString());
        metadata.put("currency", event.getCurrency());
        
        NotificationEvent notification = new NotificationEvent(
                java.util.UUID.randomUUID().toString(),
                event.getCustomerId(),
                "customer@example.com", // Should fetch from customer service
                "PAYMENT_SUCCESS",
                "Payment Successful",
                String.format("Your payment of %s %s has been processed successfully.", 
                        event.getAmount(), event.getCurrency()),
                metadata,
                "HIGH"
        );
        
        eventProducer.publishEvent(notificationEventsTopic, event.getCustomerId(), notification);
    }

    private void sendPaymentFailureNotification(PaymentProcessedEvent event) {
        Map<String, String> metadata = new HashMap<>();
        metadata.put("paymentId", event.getPaymentId());
        metadata.put("orderId", event.getOrderId());
        
        NotificationEvent notification = new NotificationEvent(
                java.util.UUID.randomUUID().toString(),
                event.getCustomerId(),
                "customer@example.com",
                "PAYMENT_FAILED",
                "Payment Failed",
                "Your payment could not be processed. Please try again.",
                metadata,
                "HIGH"
        );
        
        eventProducer.publishEvent(notificationEventsTopic, event.getCustomerId(), notification);
    }

    private boolean isDuplicateEvent(String eventId) {
        return eventLogRepository.findByEventId(eventId)
                .map(log -> log.getStatus() == EventLog.EventStatus.CONSUMED)
                .orElse(false);
    }

    private void logEventConsumption(String eventId, EventLog.EventStatus status, String errorMessage) {
        try {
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
}
