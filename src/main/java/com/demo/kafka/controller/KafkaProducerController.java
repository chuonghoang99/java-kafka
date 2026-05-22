package com.demo.kafka.controller;

import com.demo.kafka.model.OrderEvent;
import com.demo.kafka.producer.KafkaProducerService;
import com.demo.kafka.service.RealTimeLogService;
import lombok.Data;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/kafka")
@CrossOrigin(origins = "*")
public class KafkaProducerController {

    private final KafkaProducerService producerService;
    private final RealTimeLogService logService;

    public KafkaProducerController(KafkaProducerService producerService, RealTimeLogService logService) {
        this.producerService = producerService;
        this.logService = logService;
    }

    @PostMapping("/simple")
    public ResponseEntity<String> sendSimple(@RequestParam String message) {
        producerService.sendSimpleMessage(message);
        return ResponseEntity.ok("Simple message sent");
    }

    @PostMapping("/json")
    public ResponseEntity<String> sendJson(@RequestBody OrderEvent order) {
        producerService.sendJsonMessage(order);
        return ResponseEntity.ok("JSON message sent");
    }

    @PostMapping("/retry")
    public ResponseEntity<String> sendRetry(@RequestParam String message) {
        producerService.sendRetryMessage(message);
        return ResponseEntity.ok("Retry message sent");
    }

    @PostMapping("/partition")
    public ResponseEntity<String> sendPartition(@RequestParam String key, @RequestParam String message) {
        producerService.sendPartitionMessage(key, message);
        return ResponseEntity.ok("Partition message sent");
    }

    @PostMapping("/transaction")
    public ResponseEntity<String> sendTransaction(@RequestBody TransactionRequest request) {
        producerService.sendTransactionMessages(request.getMessages(), request.isShouldRollback());
        return ResponseEntity.ok("Transaction demo executed");
    }

    @GetMapping("/metrics")
    public ResponseEntity<Map<String, Integer>> getMetrics() {
        return ResponseEntity.ok(logService.getMetrics());
    }

    @PostMapping("/metrics/reset")
    public ResponseEntity<String> resetMetrics() {
        logService.resetMetrics();
        return ResponseEntity.ok("Metrics reset");
    }

    @Data
    public static class TransactionRequest {
        private List<String> messages;
        private boolean shouldRollback;
    }
}
