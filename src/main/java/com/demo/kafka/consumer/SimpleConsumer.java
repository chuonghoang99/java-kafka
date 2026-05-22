package com.demo.kafka.consumer;

import com.demo.kafka.service.RealTimeLogService;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class SimpleConsumer {

    private final RealTimeLogService logService;

    public SimpleConsumer(RealTimeLogService logService) {
        this.logService = logService;
    }

    @KafkaListener(topics = "demo-simple", groupId = "kafka-demo-group")
    public void consume(String message) {
        logService.log("CONSUMER (Simple)", "Received message from 'demo-simple': " + message, "success");
        logService.incrementMetric("received");
    }
}
