package com.kafkacamel.controller;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.Mockito.when;

import java.time.LocalDateTime;
import java.util.Map;
import java.util.Optional;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.kafkacamel.entity.MessageEvent;
import com.kafkacamel.service.DatabaseService;
import com.kafkacamel.service.GcsStorageService;
import com.kafkacamel.service.MessageProducerService;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

@ExtendWith(MockitoExtension.class)
class MftControllerTest {

    @Mock
    private GcsStorageService gcsStorageService;

    @Mock
    private MessageProducerService messageProducerService;

    @Mock
    private DatabaseService databaseService;

    @Test
    void uploadTextStoresFileAndPublishesFinalizeEvent() {
        MftController controller = new MftController(
                gcsStorageService,
                messageProducerService,
                databaseService,
                new ObjectMapper());

        GcsStorageService.StoredFileReference ref = new GcsStorageService.StoredFileReference(
                "LOCAL",
                null,
                "/tmp/incoming/sample.txt",
                "/tmp/incoming/sample.txt",
                "text/plain");

        when(gcsStorageService.storeInboundFile("sample.txt", "msg-123", "hello world"))
                .thenReturn(ref);
        when(gcsStorageService.buildFinalizeEvent(ref, "msg-123", "sample.txt", 11))
                .thenReturn(Map.of(
                        "messageId", "msg-123",
                        "fileName", "sample.txt",
                        "storageType", "LOCAL",
                        "localPath", "/tmp/incoming/sample.txt"));
        when(messageProducerService.sendMessage(org.mockito.ArgumentMatchers.anyString(), org.mockito.ArgumentMatchers.eq("msg-123")))
                .thenReturn(Map.of("status", "sent", "message_id", "msg-123"));

        ResponseEntity<Map<String, Object>> response = controller.uploadText(
                Map.of("content", "hello world", "filename", "sample.txt"),
                "msg-123");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertNotNull(response.getBody());
        assertEquals("uploaded", response.getBody().get("status"));
        assertEquals("msg-123", response.getBody().get("messageId"));
        assertEquals("LOCAL", response.getBody().get("storageType"));
    }

    @Test
    void getUploadStatusReturnsNotFoundWhenMessageDoesNotExist() {
        MftController controller = new MftController(
                gcsStorageService,
                messageProducerService,
                databaseService,
                new ObjectMapper());

        when(databaseService.findByMessageId("missing-id")).thenReturn(Optional.empty());

        ResponseEntity<Map<String, Object>> response = controller.getUploadStatus("missing-id");

        assertEquals(HttpStatus.NOT_FOUND, response.getStatusCode());
        assertNotNull(response.getBody());
        assertEquals("not_found", response.getBody().get("status"));
    }

    @Test
    void getUploadStatusReturnsMessageDetails() {
        MftController controller = new MftController(
                gcsStorageService,
                messageProducerService,
                databaseService,
                new ObjectMapper());

        MessageEvent event = MessageEvent.builder()
                .messageId("msg-456")
                .status("PROCESSED")
                .topic("messages-topic")
                .partition(0)
                .offset(42L)
                .createdAt(LocalDateTime.now().minusMinutes(1))
                .processedAt(LocalDateTime.now())
                .build();
        when(databaseService.findByMessageId("msg-456")).thenReturn(Optional.of(event));

        ResponseEntity<Map<String, Object>> response = controller.getUploadStatus("msg-456");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertEquals("PROCESSED", response.getBody().get("processingStatus"));
        assertEquals("messages-topic", response.getBody().get("topic"));
    }
}