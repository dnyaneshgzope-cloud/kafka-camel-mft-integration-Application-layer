package com.kafkacamel.controller;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.kafkacamel.entity.MessageEvent;
import com.kafkacamel.service.DatabaseService;
import com.kafkacamel.service.GcsStorageService;
import com.kafkacamel.service.MessageProducerService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.multipart.MultipartFile;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

@RestController
@RequestMapping("/api/mft")
@Slf4j
@RequiredArgsConstructor
public class MftController {

    private final GcsStorageService gcsStorageService;
    private final MessageProducerService messageProducerService;
    private final DatabaseService databaseService;
    private final ObjectMapper objectMapper;

    @PostMapping(value = "/upload", consumes = MediaType.MULTIPART_FORM_DATA_VALUE)
    public ResponseEntity<Map<String, Object>> uploadFile(
            @RequestParam("file") MultipartFile file,
            @RequestHeader(value = "X-Message-Id", required = false) String messageId) {
        try {
            if (file == null || file.isEmpty()) {
                return ResponseEntity.badRequest()
                        .body(Map.of("status", "error", "message", "Request must include a non-empty 'file' field"));
            }

            String resolvedId = (messageId != null && !messageId.isBlank())
                    ? messageId
                    : UUID.randomUUID().toString();

            String originalFilename = file.getOriginalFilename() != null
                    ? file.getOriginalFilename()
                    : "upload.bin";

            String content = new String(file.getBytes(), StandardCharsets.UTF_8);

            GcsStorageService.StoredFileReference ref =
                    gcsStorageService.storeInboundFile(originalFilename, resolvedId, content);

            Map<String, Object> finalizeEvent =
                    gcsStorageService.buildFinalizeEvent(ref, resolvedId, originalFilename, file.getSize());
            String eventJson = objectMapper.writeValueAsString(finalizeEvent);

            Map<String, Object> kafkaResult = messageProducerService.sendMessage(eventJson, resolvedId);

            Map<String, Object> response = new LinkedHashMap<>();
            response.put("status", "uploaded");
            response.put("messageId", resolvedId);
            response.put("filename", originalFilename);
            response.put("size", file.getSize());
            response.put("storageType", ref.storageType());
            response.put("storagePath", ref.path());
            response.put("kafkaResult", kafkaResult);
            return ResponseEntity.ok(response);

        } catch (Exception e) {
            String rootMsg = e.getMessage();
            Throwable root = e;
            while (root.getCause() != null) {
                root = root.getCause();
            }
            String detail = (root != e) ? rootMsg + " | root: " + root.getMessage() : rootMsg;
            log.error("Error uploading file: {}", detail, e);
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                    .body(Map.of("status", "error", "message", detail != null ? detail : "Unknown upload error"));
        }
    }

    @GetMapping("/status/{messageId}")
    public ResponseEntity<Map<String, Object>> getUploadStatus(@PathVariable String messageId) {
        try {
            Optional<MessageEvent> eventOpt = databaseService.findByMessageId(messageId);
            if (eventOpt.isEmpty()) {
                return ResponseEntity.status(HttpStatus.NOT_FOUND)
                        .body(Map.of("status", "not_found", "messageId", messageId));
            }
            MessageEvent event = eventOpt.get();
            Map<String, Object> response = new LinkedHashMap<>();
            response.put("status", "success");
            response.put("messageId", messageId);
            response.put("processingStatus", event.getStatus());
            response.put("createdAt", event.getCreatedAt());
            response.put("processedAt", event.getProcessedAt());
            response.put("topic", event.getTopic());
            response.put("partition", event.getPartition());
            response.put("offset", event.getOffset());
            if (event.getErrorMessage() != null) {
                response.put("errorMessage", event.getErrorMessage());
            }
            return ResponseEntity.ok(response);
        } catch (Exception e) {
            log.error("Error fetching upload status for messageId: {}", messageId, e);
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                    .body(Map.of("status", "error", "message", e.getMessage()));
        }
    }

    @PostMapping(value = "/upload/text", consumes = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<Map<String, Object>> uploadText(@RequestBody Map<String, String> body,
            @RequestHeader(value = "X-Message-Id", required = false) String messageId) {
        try {
            String content = body.getOrDefault("content", "");
            String filename = body.getOrDefault("filename", "postman-upload.txt");

            if (content.isBlank()) {
                return ResponseEntity.badRequest()
                        .body(Map.of("status", "error", "message", "Request body must include a non-empty 'content' field"));
            }

            String resolvedId = (messageId != null && !messageId.isBlank())
                    ? messageId
                    : UUID.randomUUID().toString();

            GcsStorageService.StoredFileReference ref =
                    gcsStorageService.storeInboundFile(filename, resolvedId, content);

            Map<String, Object> finalizeEvent =
                    gcsStorageService.buildFinalizeEvent(ref, resolvedId, filename, content.length());
            String eventJson = objectMapper.writeValueAsString(finalizeEvent);

            Map<String, Object> kafkaResult = messageProducerService.sendMessage(eventJson, resolvedId);

            Map<String, Object> response = new LinkedHashMap<>();
            response.put("status", "uploaded");
            response.put("messageId", resolvedId);
            response.put("filename", filename);
            response.put("size", content.length());
            response.put("storageType", ref.storageType());
            response.put("storagePath", ref.path());
            response.put("kafkaResult", kafkaResult);
            return ResponseEntity.ok(response);

        } catch (Exception e) {
            String rootMsg = e.getMessage();
            Throwable root = e;
            while (root.getCause() != null) {
                root = root.getCause();
            }
            String detail = (root != e) ? rootMsg + " | root: " + root.getMessage() : rootMsg;
            log.error("Error uploading text payload: {}", detail, e);
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                    .body(Map.of("status", "error", "message", detail != null ? detail : "Unknown upload error"));
        }
    }
}
