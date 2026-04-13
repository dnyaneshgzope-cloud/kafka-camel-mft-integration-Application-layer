package com.kafkacamel.controller;

import com.kafkacamel.entity.DLQMessage;
import com.kafkacamel.entity.MessageEvent;
import com.kafkacamel.service.DatabaseService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.data.web.PageableDefault;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.LocalDateTime;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

@RestController
@RequestMapping("/api/db")
@Slf4j
@RequiredArgsConstructor
public class DatabaseController {

    private final DatabaseService databaseService;

    @GetMapping("/messages")
    public ResponseEntity<Map<String, Object>> getMessages(
            @RequestParam(required = false) String status,
            @RequestParam(required = false)
            @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) LocalDateTime from,
            @RequestParam(required = false)
            @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) LocalDateTime to,
            @PageableDefault(size = 20, sort = "createdAt", direction = Sort.Direction.DESC) Pageable pageable) {
        try {
            if (from != null && to != null) {
                return pageResponse(databaseService.findByDateRange(from, to, pageable));
            }
            if (status != null && !status.isBlank()) {
                return pageResponse(databaseService.findByStatus(status, pageable));
            }
            List<MessageEvent> messages = databaseService.findAllMessages();
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("status", "success");
            body.put("count", messages.size());
            body.put("messages", messages);
            return ResponseEntity.ok(body);
        } catch (Exception e) {
            log.error("Error fetching messages from DB", e);
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                    .body(Map.of("status", "error", "message", e.getMessage()));
        }
    }

    @GetMapping("/messages/stats")
    public ResponseEntity<Map<String, Object>> getMessageStats() {
        try {
            Map<String, Long> statusCounts = databaseService.getStatusCounts();
            long total = databaseService.getTotalMessageCount();
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("status", "success");
            body.put("total", total);
            body.put("by_status", statusCounts);
            return ResponseEntity.ok(body);
        } catch (Exception e) {
            log.error("Error fetching message stats", e);
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                    .body(Map.of("status", "error", "message", e.getMessage()));
        }
    }

    @GetMapping("/messages/{messageId}")
    public ResponseEntity<Map<String, Object>> getMessageById(@PathVariable String messageId) {
        try {
            Optional<MessageEvent> event = databaseService.findByMessageId(messageId);
            if (event.isEmpty()) {
                return ResponseEntity.status(HttpStatus.NOT_FOUND)
                        .body(Map.of("status", "not_found", "messageId", messageId));
            }
            return ResponseEntity.ok(Map.of("status", "success", "message", event.get()));
        } catch (Exception e) {
            log.error("Error fetching message by ID: {}", messageId, e);
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                    .body(Map.of("status", "error", "message", e.getMessage()));
        }
    }

    @PutMapping("/messages/{messageId}/status")
    public ResponseEntity<Map<String, Object>> updateMessageStatus(
            @PathVariable String messageId,
            @RequestBody Map<String, String> body) {
        try {
            String newStatus = body.get("status");
            if (newStatus == null || newStatus.isBlank()) {
                return ResponseEntity.badRequest()
                        .body(Map.of("status", "error", "message", "Request body must contain a non-empty 'status' field"));
            }
            databaseService.updateMessageStatus(messageId, newStatus);
            Map<String, Object> resp = new LinkedHashMap<>();
            resp.put("status", "success");
            resp.put("messageId", messageId);
            resp.put("newStatus", newStatus);
            return ResponseEntity.ok(resp);
        } catch (Exception e) {
            log.error("Error updating status for messageId: {}", messageId, e);
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                    .body(Map.of("status", "error", "message", e.getMessage()));
        }
    }

    @GetMapping("/dlq")
    public ResponseEntity<Map<String, Object>> getDLQMessages(
            @RequestParam(defaultValue = "false") boolean unprocessed) {
        try {
            List<DLQMessage> messages = unprocessed
                    ? databaseService.findUnprocessedDLQMessages()
                    : databaseService.findAllDLQMessages();
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("status", "success");
            body.put("count", messages.size());
            body.put("unprocessed_only", unprocessed);
            body.put("messages", messages);
            return ResponseEntity.ok(body);
        } catch (Exception e) {
            log.error("Error fetching DLQ messages from DB", e);
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                    .body(Map.of("status", "error", "message", e.getMessage()));
        }
    }

    @GetMapping("/dlq/stats")
    public ResponseEntity<Map<String, Object>> getDLQStats() {
        try {
            long total = databaseService.getDLQCount();
            long unprocessed = databaseService.getUnprocessedDLQCount();
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("status", "success");
            body.put("total", total);
            body.put("unprocessed", unprocessed);
            body.put("processed", total - unprocessed);
            return ResponseEntity.ok(body);
        } catch (Exception e) {
            log.error("Error fetching DLQ stats", e);
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                    .body(Map.of("status", "error", "message", e.getMessage()));
        }
    }

    private ResponseEntity<Map<String, Object>> pageResponse(Page<MessageEvent> page) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("status", "success");
        body.put("page", page.getNumber());
        body.put("size", page.getSize());
        body.put("total_pages", page.getTotalPages());
        body.put("total_elements", page.getTotalElements());
        body.put("messages", page.getContent());
        return ResponseEntity.ok(body);
    }
}
