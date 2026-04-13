package com.kafkacamel.route;

import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

import org.apache.camel.Exchange;
import org.apache.camel.LoggingLevel;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.component.kafka.KafkaConstants;
import org.apache.camel.spi.IdempotentRepository;
import org.apache.camel.support.processor.idempotent.MemoryIdempotentRepository;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.kafkacamel.service.DatabaseException;
import com.kafkacamel.service.DatabaseService;

import lombok.extern.slf4j.Slf4j;

@Component
@Slf4j
public class KafkaProducerRoute extends RouteBuilder {

    private static final String HEADER_MESSAGE_ID = "messageId";
    private static final String HEADER_DUPLICATE = "duplicate";
    private static final String HEADER_DUPLICATE_RESPONSE = "duplicateResponse";

    private final ObjectMapper objectMapper;
    private final DatabaseService databaseService;
    private final IdempotentRepository idempotentRepository;

    @Value("${kafka.topic}")
    private String topic;

    public KafkaProducerRoute(ObjectMapper objectMapper, DatabaseService databaseService) {
        this.objectMapper = objectMapper;
        this.databaseService = databaseService;
        this.idempotentRepository = MemoryIdempotentRepository.memoryIdempotentRepository(5000);
    }

    @Override
    public void configure() {

        onException(DatabaseException.class)
            .routeId("database-exception-handler")
            .log(LoggingLevel.ERROR, "Database operation failed: ${exception.message}")
            .setHeader("error_reason", simple("${exception.message}"))
            .to("seda:producer-dlq");

        errorHandler(
            deadLetterChannel("seda:producer-dlq")
                .useOriginalMessage()
                .maximumRedeliveries(3)
                .redeliveryDelay(1000)
                .backOffMultiplier(2.0)
                .retryAttemptedLogLevel(LoggingLevel.WARN)
                .onRedelivery(this::handleRedelivery)
        );

        from("seda:producer-dlq")
            .routeId("app-producer-dlq")
            .log(LoggingLevel.ERROR, "App producer DLQ: forwarding to middleware DLQ handler")
            .process(this::logFailedMessage)
            .to("direct:middleware-dlq");

        from("direct:sendMessage")
            .routeId("app-producer-send-message")
            .process(this::prepareMessage)
            .choice()
                .when(header(HEADER_DUPLICATE).isEqualTo(true))
                    .setBody(header(HEADER_DUPLICATE_RESPONSE))
                    .stop()
            .end()
            .idempotentConsumer(header(HEADER_MESSAGE_ID), idempotentRepository)
                .skipDuplicate(true)
                .process(this::saveMessageToDatabase)
                .toD("kafka:{{kafka.topic}}?brokers={{kafka.brokers}}")
                .process(this::updateMessageStatusAfterKafkaPublish)
                .process(this::buildSuccessResponse);
    }

    private void handleRedelivery(Exchange exchange) {
        int attempt = exchange.getProperty(Exchange.REDELIVERY_COUNTER, Integer.class);
        log.warn("Redelivery attempt {} for message ID: {}", attempt,
            exchange.getIn().getHeader(HEADER_MESSAGE_ID));
    }

    private void logFailedMessage(Exchange exchange) {
        String messageId = exchange.getIn().getHeader(HEADER_MESSAGE_ID, String.class);
        String body = exchange.getIn().getBody(String.class);
        log.error("Message failed permanently. MessageId: {}, Body: {}", messageId, body);

        try {
            if (messageId != null) {
                databaseService.updateMessageStatus(messageId, "FAILED");
            }
        } catch (Exception e) {
            log.error("Failed to update message status to FAILED", e);
        }
    }

    private void saveMessageToDatabase(Exchange exchange) throws DatabaseException {
        try {
            String messageId = exchange.getIn().getHeader(HEADER_MESSAGE_ID, String.class);
            String body = exchange.getIn().getBody(String.class);
            Long timestamp = System.currentTimeMillis();

            databaseService.saveMessage(messageId, body, timestamp);
            log.info("Message persisted to database with ID: {}", messageId);
        } catch (DatabaseException e) {
            log.error("Database save failed: {}", e.getMessage());
            throw e;
        } catch (Exception e) {
            log.error("Unexpected error while saving message to database", e);
            throw new DatabaseException("Failed to save message to database: " + e.getMessage(), e);
        }
    }

    private void updateMessageStatusAfterKafkaPublish(Exchange exchange) {
        try {
            String messageId = exchange.getIn().getHeader(HEADER_MESSAGE_ID, String.class);
            if (messageId != null) {
                databaseService.updateMessageStatus(messageId, "SENT_TO_KAFKA");
                log.info("Message status updated to SENT_TO_KAFKA for ID: {}", messageId);
            }
        } catch (Exception e) {
            log.warn("Failed to update message status after Kafka publish: {}", e.getMessage());
        }
    }

    private void prepareMessage(Exchange exchange) {
        String message = exchange.getIn().getBody(String.class);
        String messageId = exchange.getIn().getHeader(HEADER_MESSAGE_ID, String.class);
        if (messageId == null || messageId.isBlank()) {
            messageId = UUID.randomUUID().toString();
        }

        if (idempotentRepository.contains(messageId)) {
            exchange.getIn().setHeader(HEADER_DUPLICATE, true);
            Map<String, Object> response = Map.of(
                "status", HEADER_DUPLICATE,
                "message_id", messageId,
                "topic", topic,
                "message", message
            );
            exchange.getIn().setHeader(HEADER_DUPLICATE_RESPONSE, response);
            return;
        }

        Map<String, Object> payload = new HashMap<>();
        payload.put(HEADER_MESSAGE_ID, messageId);
        payload.put("content", message);
        payload.put("timestamp", String.valueOf(System.currentTimeMillis()));

        exchange.getIn().setHeader(HEADER_MESSAGE_ID, messageId);
        exchange.getIn().setHeader(KafkaConstants.KEY, messageId);
        try {
            exchange.getIn().setBody(objectMapper.writeValueAsString(payload));
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize message payload", e);
        }
    }

    private void buildSuccessResponse(Exchange exchange) {
        String messageId = exchange.getIn().getHeader(HEADER_MESSAGE_ID, String.class);
        exchange.getIn().setBody(Map.of(
            "status", "sent",
            "message_id", messageId,
            "topic", topic
        ));
    }
}
