package com.eventdriven.event;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.EqualsAndHashCode;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
@EqualsAndHashCode(callSuper = true)
public class OrderUpdatedEvent extends BaseEvent {
    
    private String orderId;
    private String customerId;
    private String previousStatus;
    private String newStatus;
    private String reason;
    
    public OrderUpdatedEvent(String orderId, String customerId, String previousStatus, 
                            String newStatus, String reason) {
        super("ORDER_UPDATED");
        this.orderId = orderId;
        this.customerId = customerId;
        this.previousStatus = previousStatus;
        this.newStatus = newStatus;
        this.reason = reason;
        this.setSource("order-service");
    }
}
