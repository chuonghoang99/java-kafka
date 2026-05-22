package com.demo.kafka.consumer;

import com.demo.kafka.model.OrderEvent;
import com.demo.kafka.service.RealTimeLogService;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class JsonConsumer {

    private final RealTimeLogService logService;
    private final ObjectMapper objectMapper;

    public JsonConsumer(RealTimeLogService logService, ObjectMapper objectMapper) {
        this.logService = logService;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics = "demo-json", groupId = "kafka-demo-group")
    public void consume(String message) {
        try {
            OrderEvent order = objectMapper.readValue(message, OrderEvent.class);
            String formattedOrder = String.format("OrderID: %s | Product: %s | Qty: %d | Price: $%.2f",
                    order.getOrderId(), order.getProductName(), order.getQuantity(), order.getPrice());
            logService.log("CONSUMER (JSON)", "Received & Deserialized: " + formattedOrder, "success");
            logService.incrementMetric("received");
        } catch (Exception e) {
            logService.log("CONSUMER (JSON)", "Error deserializing message: " + message + " | Error: " + e.getMessage(), "error");
        }
    }
}
