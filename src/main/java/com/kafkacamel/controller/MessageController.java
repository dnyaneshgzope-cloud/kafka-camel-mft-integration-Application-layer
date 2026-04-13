package com.kafkacamel.controller;

import com.kafkacamel.service.MessageProducerService;
import com.kafkacamel.service.MessageConsumerService;
import com.kafkacamel.service.DLQStore;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api")
@Slf4j
public class MessageController {

    private final MessageProducerService messageProducerService;
    private final MessageConsumerService messageConsumerService;
    private final DLQStore dlqStore;

    public MessageController(MessageProducerService messageProducerService,
                             MessageConsumerService messageConsumerService,
                             DLQStore dlqStore) {
        this.messageProducerService = messageProducerService;
        this.messageConsumerService = messageConsumerService;
        this.dlqStore = dlqStore;
    }

    @PostMapping("/send")
    public ResponseEntity<Map<String, Object>> sendMessage(
        @RequestBody String message,
        @RequestHeader(value = "X-Message-Id", required = false) String messageId
    ) {
        try {
            Map<String, Object> result = messageProducerService.sendMessage(message, messageId);
            return ResponseEntity.ok(result);
        } catch (Exception e) {
            log.error("Error sending message", e);
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                .body(Map.of("status", "error", "message", e.getMessage()));
        }
    }

    @GetMapping("/messages")
    public ResponseEntity<Map<String, Object>> getMessages() {
        try {
            List<String> messages = messageConsumerService.getAllMessages();
            return ResponseEntity.ok(Map.of(
                "status", "success",
                "count", messages.size(),
                "messages", messages
            ));
        } catch (Exception e) {
            log.error("Error retrieving messages", e);
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                .body(Map.of("status", "error", "message", e.getMessage()));
        }
    }

    @GetMapping("/messages/count")
    public ResponseEntity<Map<String, Object>> getMessageCount() {
        try {
            int count = messageConsumerService.getMessageCount();
            return ResponseEntity.ok(Map.of(
                "status", "success",
                "count", count
            ));
        } catch (Exception e) {
            log.error("Error getting message count", e);
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                .body(Map.of("status", "error", "message", e.getMessage()));
        }
    }

    @DeleteMapping("/messages")
    public ResponseEntity<Map<String, String>> clearMessages() {
        try {
            messageConsumerService.clearMessages();
            return ResponseEntity.ok(Map.of("status", "cleared"));
        } catch (Exception e) {
            log.error("Error clearing messages", e);
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                .body(Map.of("status", "error", "message", e.getMessage()));
        }
    }

    @GetMapping("/dlq/messages")
    public ResponseEntity<Map<String, Object>> getDLQMessages() {
        try {
            List<Map<String, Object>> dlqMessages = dlqStore.getDLQMessages();
            return ResponseEntity.ok(Map.of(
                "status", "success",
                "count", dlqMessages.size(),
                "messages", dlqMessages
            ));
        } catch (Exception e) {
            log.error("Error retrieving DLQ messages", e);
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                .body(Map.of("status", "error", "message", e.getMessage()));
        }
    }

    @GetMapping("/dlq/count")
    public ResponseEntity<Map<String, Object>> getDLQCount() {
        try {
            int count = dlqStore.count();
            return ResponseEntity.ok(Map.of(
                "status", "success",
                "count", count
            ));
        } catch (Exception e) {
            log.error("Error getting DLQ count", e);
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                .body(Map.of("status", "error", "message", e.getMessage()));
        }
    }

    @DeleteMapping("/dlq/clear")
    public ResponseEntity<Map<String, String>> clearDLQ() {
        try {
            dlqStore.clearDLQ();
            return ResponseEntity.ok(Map.of("status", "dlq_cleared"));
        } catch (Exception e) {
            log.error("Error clearing DLQ", e);
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                .body(Map.of("status", "error", "message", e.getMessage()));
        }
    }

    @GetMapping("/health")
    public ResponseEntity<Map<String, String>> health() {
        return ResponseEntity.ok(Map.of("status", "up", "service", "kafka-camel-microservice"));
    }

    @GetMapping("/info")
    public ResponseEntity<Map<String, String>> info() {
        return ResponseEntity.ok(Map.of(
            "service", "kafka-camel-microservice",
            "type", "kafka-producer-consumer",
            "version", "1.0.0"
        ));
    }
}
