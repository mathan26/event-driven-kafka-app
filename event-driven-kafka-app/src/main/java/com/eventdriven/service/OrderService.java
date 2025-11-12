package com.eventdriven.service;

import com.eventdriven.event.OrderCreatedEvent;
import com.eventdriven.event.OrderUpdatedEvent;
import com.eventdriven.model.Order;
import com.eventdriven.model.OrderItem;
import com.eventdriven.producer.EventProducer;
import com.eventdriven.repository.OrderRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.cache.annotation.CacheEvict;
import org.springframework.cache.annotation.Cacheable;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.util.List;
import java.util.stream.Collectors;

@Slf4j
@Service
@RequiredArgsConstructor
public class OrderService {

    private final OrderRepository orderRepository;
    private final EventProducer eventProducer;

    @Value("${app.kafka.topics.order-events}")
    private String orderEventsTopic;

    @Transactional
    public Order createOrder(Order order) {
        log.info("Creating order for customer: {}", order.getCustomerId());
        
        // Calculate total amount
        BigDecimal totalAmount = order.getItems().stream()
                .map(item -> item.getPrice().multiply(BigDecimal.valueOf(item.getQuantity())))
                .reduce(BigDecimal.ZERO, BigDecimal::add);
        
        order.setTotalAmount(totalAmount);
        order.setStatus(Order.OrderStatus.CREATED);
        
        // Save order
        Order savedOrder = orderRepository.save(order);
        
        // Create and publish event
        OrderCreatedEvent event = new OrderCreatedEvent(
                savedOrder.getId(),
                savedOrder.getCustomerId(),
                convertToEventItems(savedOrder.getItems()),
                savedOrder.getTotalAmount(),
                savedOrder.getCurrency()
        );
        
        // Use customer ID as partition key for ordering guarantees
        eventProducer.publishEvent(orderEventsTopic, savedOrder.getCustomerId(), event);
        
        log.info("Order created successfully: {}", savedOrder.getId());
        return savedOrder;
    }

    @Transactional
    @CacheEvict(value = "orders", key = "#orderId")
    public Order updateOrderStatus(String orderId, Order.OrderStatus newStatus, String reason) {
        log.info("Updating order status: {} to {}", orderId, newStatus);
        
        Order order = orderRepository.findById(orderId)
                .orElseThrow(() -> new RuntimeException("Order not found: " + orderId));
        
        Order.OrderStatus previousStatus = order.getStatus();
        order.setStatus(newStatus);
        
        Order updatedOrder = orderRepository.save(order);
        
        // Publish order updated event
        OrderUpdatedEvent event = new OrderUpdatedEvent(
                updatedOrder.getId(),
                updatedOrder.getCustomerId(),
                previousStatus.name(),
                newStatus.name(),
                reason
        );
        
        eventProducer.publishEvent(orderEventsTopic, updatedOrder.getCustomerId(), event);
        
        log.info("Order status updated successfully: {}", orderId);
        return updatedOrder;
    }

    @Cacheable(value = "orders", key = "#orderId")
    public Order getOrder(String orderId) {
        return orderRepository.findById(orderId)
                .orElseThrow(() -> new RuntimeException("Order not found: " + orderId));
    }

    public List<Order> getOrdersByCustomer(String customerId) {
        return orderRepository.findByCustomerId(customerId);
    }

    public List<Order> getOrdersByStatus(Order.OrderStatus status) {
        return orderRepository.findByStatus(status);
    }

    private List<OrderCreatedEvent.OrderItem> convertToEventItems(List<OrderItem> items) {
        return items.stream()
                .map(item -> new OrderCreatedEvent.OrderItem(
                        item.getProductId(),
                        item.getProductName(),
                        item.getQuantity(),
                        item.getPrice()
                ))
                .collect(Collectors.toList());
    }
}
