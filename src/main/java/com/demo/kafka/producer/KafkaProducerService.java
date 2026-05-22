package com.demo.kafka.producer;

import com.demo.kafka.model.OrderEvent;
import com.demo.kafka.service.RealTimeLogService;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.List;

@Service
@Slf4j
public class KafkaProducerService {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final KafkaTemplate<String, String> transactionalKafkaTemplate;
    private final RealTimeLogService logService;
    private final ObjectMapper objectMapper;

    public KafkaProducerService(
            KafkaTemplate<String, String> kafkaTemplate,
            @Qualifier("transactionalKafkaTemplate") KafkaTemplate<String, String> transactionalKafkaTemplate,
            RealTimeLogService logService,
            ObjectMapper objectMapper) {
        this.kafkaTemplate = kafkaTemplate;
        this.transactionalKafkaTemplate = transactionalKafkaTemplate;
        this.logService = logService;
        this.objectMapper = objectMapper;
    }

    public void sendSimpleMessage(String message) {
        logService.log("PRODUCER", "Sending string message to 'demo-simple': " + message, "info");
        kafkaTemplate.send("demo-simple", message);
        logService.incrementMetric("sent");
    }

    public void sendJsonMessage(OrderEvent order) {
        try {
            String json = objectMapper.writeValueAsString(order);
            logService.log("PRODUCER", "Sending JSON OrderEvent to 'demo-json': " + json, "info");
            kafkaTemplate.send("demo-json", json);
            logService.incrementMetric("sent");
        } catch (Exception e) {
            logService.log("PRODUCER", "Failed to serialize OrderEvent: " + e.getMessage(), "error");
        }
    }

    public void sendRetryMessage(String message) {
        logService.log("PRODUCER", "Sending message to 'demo-retry': " + message, "info");
        kafkaTemplate.send("demo-retry", message);
        logService.incrementMetric("sent");
    }

    public void sendPartitionMessage(String key, String message) {
        logService.log("PRODUCER", String.format("Sending partition message [Key: %s] to 'demo-partition': %s", key, message), "info");
        kafkaTemplate.send("demo-partition", key, message);
        logService.incrementMetric("sent");
    }

    public void sendTransactionMessages(List<String> messages, boolean shouldRollback) {
        logService.log("PRODUCER (Tx)", "Initiating Kafka Transaction...", "info");
        try {
            transactionalKafkaTemplate.executeInTransaction(operations -> {
                for (String msg : messages) {
                    operations.send("demo-transaction", msg);
                    logService.log("PRODUCER (Tx)", "Sent transactional message (pending commit): " + msg, "info");
                    logService.incrementMetric("sent");
                }
                if (shouldRollback) {
                    logService.log("PRODUCER (Tx)", "⏳ Messages sent but NOT committed yet. Waiting 1.5s so read_uncommitted consumer can read them...", "warning");
                    try { Thread.sleep(1500); } catch (InterruptedException ignored) {}
                    logService.log("PRODUCER (Tx)", "Triggering transaction ROLLBACK (simulating exception)...", "error");
                    throw new RuntimeException("Simulated transaction failure");
                }
                return true;
            });
            logService.log("PRODUCER (Tx)", "Transaction COMMITTED successfully!", "success");
        } catch (Exception e) {
            logService.log("PRODUCER (Tx)", "Transaction ROLLED BACK! Reason: " + e.getMessage(), "error");
        }
    }
}
