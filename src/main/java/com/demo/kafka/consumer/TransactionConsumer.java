package com.demo.kafka.consumer;

import com.demo.kafka.service.RealTimeLogService;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class TransactionConsumer {

    private final RealTimeLogService logService;

    public TransactionConsumer(RealTimeLogService logService) {
        this.logService = logService;
    }

    @KafkaListener(
            topics = "demo-transaction",
            groupId = "tx-committed-group",
            containerFactory = "committedKafkaListenerContainerFactory"
    )
    public void consumeCommitted(String message) {
        logService.log("TX-CONSUMER (Committed)", "SUCCESS - Received committed message: " + message, "success");
        logService.incrementMetric("received");
    }

    @KafkaListener(
            topics = "demo-transaction",
            groupId = "tx-uncommitted-group",
            containerFactory = "uncommittedKafkaListenerContainerFactory"
    )
    public void consumeUncommitted(String message) {
        logService.log("TX-CONSUMER (Uncommitted)", "WARNING - Received message (might be uncommitted!): " + message, "warning");
        logService.incrementMetric("received");
    }
}
