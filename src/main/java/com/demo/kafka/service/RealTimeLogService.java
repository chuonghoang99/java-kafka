package com.demo.kafka.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

@Service
@Slf4j
public class RealTimeLogService {

    private final SimpMessagingTemplate messagingTemplate;
    private final DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS");
    
    // Store simple metrics in memory for demo dashboard
    private final Map<String, AtomicInteger> metrics = new ConcurrentHashMap<>();

    public RealTimeLogService(SimpMessagingTemplate messagingTemplate) {
        this.messagingTemplate = messagingTemplate;
        metrics.put("sent", new AtomicInteger(0));
        metrics.put("received", new AtomicInteger(0));
        metrics.put("retry", new AtomicInteger(0));
        metrics.put("dlt", new AtomicInteger(0));
    }

    public void log(String category, String message, String type) {
        String timestamp = LocalDateTime.now().format(formatter);
        
        // Print to server standard logs
        switch (type.toLowerCase()) {
            case "error" -> log.error("[{}] {}", category, message);
            case "warning" -> log.warn("[{}] {}", category, message);
            default -> log.info("[{}] {}", category, message);
        }

        // Send payload via WebSocket
        Map<String, Object> logPayload = new HashMap<>();
        logPayload.put("timestamp", timestamp);
        logPayload.put("category", category);
        logPayload.put("message", message);
        logPayload.put("type", type);

        messagingTemplate.convertAndSend("/topic/logs", logPayload);
    }

    public void incrementMetric(String metricName) {
        if (metrics.containsKey(metricName)) {
            int newVal = metrics.get(metricName).incrementAndGet();
            messagingTemplate.convertAndSend("/topic/metrics/" + metricName, newVal);
        }
    }

    public Map<String, Integer> getMetrics() {
        Map<String, Integer> currentMetrics = new HashMap<>();
        metrics.forEach((k, v) -> currentMetrics.put(k, v.get()));
        return currentMetrics;
    }

    public void resetMetrics() {
        metrics.forEach((k, v) -> {
            v.set(0);
            messagingTemplate.convertAndSend("/topic/metrics/" + k, 0);
        });
        log("SYSTEM", "Metrics have been reset.", "info");
    }
}
