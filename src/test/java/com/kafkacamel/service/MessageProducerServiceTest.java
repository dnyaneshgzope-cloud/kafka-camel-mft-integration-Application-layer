package com.kafkacamel.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Map;

import org.apache.camel.ProducerTemplate;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class MessageProducerServiceTest {

    @Mock
    private ProducerTemplate producerTemplate;

    @Test
    void sendMessageReturnsTypedMapFromCamelRoute() {
        MessageProducerService service = new MessageProducerService(producerTemplate);
        when(producerTemplate.requestBodyAndHeaders(
                eq("direct:sendMessage"),
                eq("payload"),
                eq(Map.of("messageId", "msg-123")),
                eq(Object.class)))
                .thenReturn(Map.of("status", "sent", "message_id", "msg-123"));

        Map<String, Object> response = service.sendMessage("payload", "msg-123");

        assertEquals("sent", response.get("status"));
        assertEquals("msg-123", response.get("message_id"));
        verify(producerTemplate).requestBodyAndHeaders(
                "direct:sendMessage",
                "payload",
                Map.of("messageId", "msg-123"),
                Object.class);
    }

    @Test
    void sendMessageWrapsRuntimeExceptions() {
        MessageProducerService service = new MessageProducerService(producerTemplate);
        when(producerTemplate.requestBodyAndHeaders(
                eq("direct:sendMessage"),
                eq("payload"),
                eq(Map.of()),
                eq(Object.class)))
                .thenThrow(new RuntimeException("broker unavailable"));

        MessageSendException exception = assertThrows(
                MessageSendException.class,
                () -> service.sendMessage("payload", null));

        assertEquals("Failed to send message: broker unavailable", exception.getMessage());
    }
}