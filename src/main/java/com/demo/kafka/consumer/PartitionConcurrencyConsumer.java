package com.demo.kafka.consumer;

import com.demo.kafka.service.RealTimeLogService;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

@Component
public class PartitionConcurrencyConsumer {

    private final RealTimeLogService logService;

    public PartitionConcurrencyConsumer(RealTimeLogService logService) {
        this.logService = logService;
    }

    @KafkaListener(
            topics = "demo-partition",
            groupId = "partition-demo-group",
            concurrency = "3"
    )
    public void consume(String message,
                        @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                        @Header(value = KafkaHeaders.RECEIVED_KEY, required = false) String key,
                        @Header(KafkaHeaders.OFFSET) long offset) {
        
        String threadName = Thread.currentThread().getName();
        // Shorten the thread name to make it look clean on the UI
        String simpleThreadName = threadName.contains("-") ? threadName.substring(threadName.lastIndexOf("-") + 1) : threadName;
        
        String logMsg = String.format("Message [Key: %s | Partition: %d | Offset: %d] on Thread [id-%s]: %s",
                key != null ? key : "None", partition, offset, simpleThreadName, message);
                
        logService.log("CONCURRENCY (Partition)", logMsg, "success");
        logService.incrementMetric("received");
    }
}
