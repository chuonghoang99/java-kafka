package com.demo.kafka.consumer;

import com.demo.kafka.service.RealTimeLogService;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.retry.annotation.Backoff;
import org.springframework.kafka.retrytopic.DltStrategy;
import org.springframework.kafka.retrytopic.TopicSuffixingStrategy;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

@Component
public class RetryDltConsumer {

    private final RealTimeLogService logService;

    public RetryDltConsumer(RealTimeLogService logService) {
        this.logService = logService;
    }

    @RetryableTopic(
            attempts = "4", // 1 initial + 3 retries
            backoff = @Backoff(delay = 2000, multiplier = 2.0), // Delay: 2s -> 4s -> 8s
            topicSuffixingStrategy = TopicSuffixingStrategy.SUFFIX_WITH_DELAY_VALUE,
            dltStrategy = DltStrategy.FAIL_ON_ERROR
    )
    @KafkaListener(topics = "demo-retry", groupId = "kafka-demo-group")
    public void consume(String message, 
                        @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
                        @Header(value = "kafka_deliveryAttempt", defaultValue = "1") int attempt) {
        
        logService.log("CONSUMER (Retry)", String.format("Processing message on '%s' (Attempt: %d): %s", topic, attempt, message), "warning");
        
        if (message.toLowerCase().contains("fail") || message.toLowerCase().contains("error")) {
            logService.log("CONSUMER (Retry)", "Simulated processing exception for message!", "error");
            logService.incrementMetric("retry");
            throw new RuntimeException("Simulated error processing message: " + message);
        }

        logService.log("CONSUMER (Retry)", "Message processed successfully!", "success");
        logService.incrementMetric("received");
    }

    @DltHandler
    public void handleDlt(String message, 
                          @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
        logService.log("DLT", String.format("Failed all retries! Message routed to DLT '%s': %s", topic, message), "error");
        logService.incrementMetric("dlt");
    }
}
