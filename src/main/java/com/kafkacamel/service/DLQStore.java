package com.kafkacamel.service;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import org.springframework.stereotype.Service;

@Service
public class DLQStore {
    private final List<Map<String, Object>> dlqMessages = Collections.synchronizedList(new ArrayList<>());

    public void addDLQMessage(String message, String error, long timestamp) {
        // Map.of() is allocation-free for small fixed-key maps and avoids HashMap resizing
        dlqMessages.add(Map.of("message", message, "error", error, "timestamp", timestamp));
    }

    public List<Map<String, Object>> getDLQMessages() {
        return new ArrayList<>(dlqMessages);
    }

    public void clearDLQ() {
        dlqMessages.clear();
    }

    public int count() {
        return dlqMessages.size();
    }
}
