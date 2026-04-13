package com.kafkacamel.service;

public class MessageSendException extends RuntimeException {

    public MessageSendException(String message, Throwable cause) {
        super(message, cause);
    }
}
