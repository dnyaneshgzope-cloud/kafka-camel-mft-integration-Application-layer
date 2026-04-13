package com.kafkacamel.service;

import org.apache.camel.ProducerTemplate;
import org.springframework.stereotype.Service;

import java.util.HashMap;
import java.util.Map;

@Service
public class MessageProducerService {
    private final ProducerTemplate producerTemplate;

    public MessageProducerService(ProducerTemplate producerTemplate) {
        this.producerTemplate = producerTemplate;
    }

    public Map<String, Object> sendMessage(String message, String messageId) {
        try {
            Map<String, Object> headers = new HashMap<>();
            if (messageId != null && !messageId.isBlank()) {
                headers.put("messageId", messageId);
            }

            Object response = producerTemplate.requestBodyAndHeaders(
                "direct:sendMessage",
                message,
                headers,
                Object.class
            );

            if (response instanceof Map<?, ?> responseMap) {
                Map<String, Object> typed = new HashMap<>();
                for (Map.Entry<?, ?> entry : responseMap.entrySet()) {
                    if (entry.getKey() != null) {
                        typed.put(entry.getKey().toString(), entry.getValue());
                    }
                }
                return typed;
            }

            return Map.of("status", "error", "message", "Unexpected response type");
        } catch (RuntimeException e) {
            throw new MessageSendException("Failed to send message: " + e.getMessage(), e);
        }
    }
}
