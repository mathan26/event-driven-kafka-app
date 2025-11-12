package com.eventdriven.dto;

import com.eventdriven.model.Order;
import jakarta.validation.constraints.NotNull;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class UpdateOrderStatusRequest {
    
    @NotNull(message = "New status is required")
    private Order.OrderStatus newStatus;
    
    private String reason;
}
