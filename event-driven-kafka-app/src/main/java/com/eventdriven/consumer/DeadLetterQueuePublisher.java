package com.eventdriven.consumer;

import com.eventdriven.model.EventLog;
import com.eventdriven.repository.EventLogRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

@Slf4j
@Component
@RequiredArgsConstructor
public class DeadLetterQueuePublisher {

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final EventLogRepository eventLogRepository;
    private final ObjectMapper objectMapper;

    @Value("${app.kafka.topics.dead-letter-queue}")
    private String dlqTopic;

    @Value("${app.event.retry.max-attempts:3}")
    private int maxRetryAttempts;

    public void publishToDeadLetterQueue(ConsumerRecord<String, ?> record, Exception exception) {
        try {
            String eventId = extractEventId(record.value());
            
            // Check retry count
            EventLog eventLog = eventLogRepository.findByEventId(eventId).orElse(null);
            
            if (eventLog != null && eventLog.getRetryCount() >= maxRetryAttempts) {
                log.warn("Max retry attempts reached for event: {}, sending to DLQ", eventId);
                
                // Create DLQ message with metadata
                Map<String, Object> dlqMessage = new HashMap<>();
                dlqMessage.put("originalTopic", record.topic());
                dlqMessage.put("originalPartition", record.partition());
                dlqMessage.put("originalOffset", record.offset());
                dlqMessage.put("originalKey", record.key());
                dlqMessage.put("originalValue", record.value());
                dlqMessage.put("errorMessage", exception.getMessage());
                dlqMessage.put("errorClass", exception.getClass().getName());
                dlqMessage.put("retryCount", eventLog.getRetryCount());
                dlqMessage.put("timestamp", Instant.now().toString());
                
                // Publish to DLQ
                kafkaTemplate.send(dlqTopic, record.key(), dlqMessage)
                    .whenComplete((result, ex) -> {
                        if (ex == null) {
                            log.info("Message sent to DLQ successfully: {}", eventId);
                            updateEventLogDLQ(eventLog);
                        } else {
                            log.error("Failed to send message to DLQ: {}", eventId, ex);
                        }
                    });
            }
        } catch (Exception e) {
            log.error("Error publishing to DLQ", e);
        }
    }

    private String extractEventId(Object event) {
        try {
            Map<String, Object> eventMap = objectMapper.convertValue(event, Map.class);
            return (String) eventMap.get("eventId");
        } catch (Exception e) {
            log.error("Failed to extract eventId", e);
            return null;
        }
    }

    private void updateEventLogDLQ(EventLog eventLog) {
        try {
            eventLog.setStatus(EventLog.EventStatus.DEAD_LETTER);
            eventLog.setProcessedAt(Instant.now());
            eventLogRepository.save(eventLog);
        } catch (Exception e) {
            log.error("Failed to update event log for DLQ", e);
        }
    }
}
