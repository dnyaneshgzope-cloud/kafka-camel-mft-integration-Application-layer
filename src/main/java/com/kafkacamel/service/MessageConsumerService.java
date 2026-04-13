package com.kafkacamel.service;

import org.springframework.stereotype.Service;

import java.util.List;

@Service
public class MessageConsumerService {

    private final MessageStore messageStore;

    public MessageConsumerService(MessageStore messageStore) {
        this.messageStore = messageStore;
    }

    public void storeMessage(String message) {
        messageStore.addMessage(message);
    }

    public List<String> getAllMessages() {
        return messageStore.getMessages();
    }

    public int getMessageCount() {
        return messageStore.count();
    }

    public void clearMessages() {
        messageStore.clear();
    }
}
