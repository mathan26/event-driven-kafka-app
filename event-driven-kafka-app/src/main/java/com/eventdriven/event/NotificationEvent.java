package com.eventdriven.event;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.EqualsAndHashCode;
import lombok.NoArgsConstructor;

import java.util.Map;

@Data
@NoArgsConstructor
@AllArgsConstructor
@EqualsAndHashCode(callSuper = true)
public class NotificationEvent extends BaseEvent {
    
    private String notificationId;
    private String recipientId;
    private String recipientEmail;
    private String notificationType;
    private String subject;
    private String message;
    private Map<String, String> metadata;
    private String priority;
    
    public NotificationEvent(String notificationId, String recipientId, String recipientEmail,
                            String notificationType, String subject, String message,
                            Map<String, String> metadata, String priority) {
        super("NOTIFICATION");
        this.notificationId = notificationId;
        this.recipientId = recipientId;
        this.recipientEmail = recipientEmail;
        this.notificationType = notificationType;
        this.subject = subject;
        this.message = message;
        this.metadata = metadata;
        this.priority = priority;
        this.setSource("notification-service");
    }
}
