package com.eventdriven.consumer;

import com.eventdriven.event.NotificationEvent;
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

@Slf4j
@Component
@RequiredArgsConstructor
public class NotificationEventConsumer {

    private final EventLogRepository eventLogRepository;
    private final DeadLetterQueuePublisher dlqPublisher;

    @KafkaListener(
        topics = "${app.kafka.topics.notification-events}",
        groupId = "${spring.kafka.consumer.group-id}",
        containerFactory = "singleRecordKafkaListenerContainerFactory"
    )
    @Transactional
    public void consumeNotificationEvent(
            ConsumerRecord<String, NotificationEvent> record,
            Acknowledgment acknowledgment) {
        
        NotificationEvent event = record.value();
        
        log.info("Processing notification event: notificationId={}, type={}, recipient={}", 
                event.getNotificationId(), event.getNotificationType(), event.getRecipientEmail());
        
        try {
            // Idempotency check
            if (isDuplicateEvent(event.getEventId())) {
                log.warn("Duplicate notification event detected, skipping: {}", event.getEventId());
                acknowledgment.acknowledge();
                return;
            }
            
            // Process notification
            sendNotification(event);
            
            // Log successful consumption
            logEventConsumption(event.getEventId(), EventLog.EventStatus.CONSUMED, null);
            
            // Acknowledge
            acknowledgment.acknowledge();
            
            log.info("Notification event processed successfully: {}", event.getNotificationId());
            
        } catch (Exception e) {
            log.error("Failed to process notification event: {}", event.getNotificationId(), e);
            logEventConsumption(event.getEventId(), EventLog.EventStatus.FAILED, e.getMessage());
            
            // Send to DLQ
            dlqPublisher.publishToDeadLetterQueue(record, e);
            
            // Acknowledge to prevent infinite retry
            acknowledgment.acknowledge();
        }
    }

    private void sendNotification(NotificationEvent event) {
        log.info("Sending notification: type={}, recipient={}, priority={}", 
                event.getNotificationType(), event.getRecipientEmail(), event.getPriority());
        
        // Implement actual notification sending logic
        // Examples:
        // - Email service integration
        // - SMS service integration
        // - Push notification service
        // - In-app notification
        
        switch (event.getNotificationType()) {
            case "PAYMENT_SUCCESS":
                sendPaymentSuccessNotification(event);
                break;
            case "PAYMENT_FAILED":
                sendPaymentFailureNotification(event);
                break;
            case "ORDER_CONFIRMATION":
                sendOrderConfirmationNotification(event);
                break;
            default:
                log.warn("Unknown notification type: {}", event.getNotificationType());
        }
        
        log.info("Notification sent successfully: {}", event.getNotificationId());
    }

    private void sendPaymentSuccessNotification(NotificationEvent event) {
        // Simulate email sending
        log.info("Sending payment success email to: {}", event.getRecipientEmail());
        log.info("Subject: {}", event.getSubject());
        log.info("Message: {}", event.getMessage());
        
        // In production, integrate with email service (SendGrid, AWS SES, etc.)
    }

    private void sendPaymentFailureNotification(NotificationEvent event) {
        log.info("Sending payment failure email to: {}", event.getRecipientEmail());
        log.info("Subject: {}", event.getSubject());
        log.info("Message: {}", event.getMessage());
    }

    private void sendOrderConfirmationNotification(NotificationEvent event) {
        log.info("Sending order confirmation email to: {}", event.getRecipientEmail());
        log.info("Subject: {}", event.getSubject());
        log.info("Message: {}", event.getMessage());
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
