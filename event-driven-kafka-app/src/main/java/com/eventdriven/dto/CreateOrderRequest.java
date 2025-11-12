package com.eventdriven.dto;

import com.eventdriven.model.Order;
import com.eventdriven.model.OrderItem;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.util.List;
import java.util.stream.Collectors;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class CreateOrderRequest {
    
    @NotBlank(message = "Customer ID is required")
    private String customerId;
    
    @NotEmpty(message = "Order must have at least one item")
    @Valid
    private List<OrderItemDto> items;
    
    @NotBlank(message = "Currency is required")
    private String currency;
    
    public Order toOrder() {
        Order order = new Order();
        order.setCustomerId(customerId);
        order.setCurrency(currency);
        
        List<OrderItem> orderItems = items.stream()
                .map(dto -> {
                    OrderItem item = new OrderItem();
                    item.setOrder(order);
                    item.setProductId(dto.getProductId());
                    item.setProductName(dto.getProductName());
                    item.setQuantity(dto.getQuantity());
                    item.setPrice(dto.getPrice());
                    return item;
                })
                .collect(Collectors.toList());
        
        order.setItems(orderItems);
        return order;
    }
    
    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class OrderItemDto {
        @NotBlank(message = "Product ID is required")
        private String productId;
        
        @NotBlank(message = "Product name is required")
        private String productName;
        
        @NotNull(message = "Quantity is required")
        private Integer quantity;
        
        @NotNull(message = "Price is required")
        private BigDecimal price;
    }
}
