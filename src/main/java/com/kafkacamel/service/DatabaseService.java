package com.kafkacamel.service;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.kafkacamel.entity.DLQMessage;
import com.kafkacamel.entity.MessageEvent;
import com.kafkacamel.repository.DLQMessageRepository;
import com.kafkacamel.repository.MessageEventRepository;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Service
@Slf4j
@RequiredArgsConstructor
public class DatabaseService {

    private final MessageEventRepository messageEventRepository;
    private final DLQMessageRepository dlqMessageRepository;

    /**
     * Upsert a message record using a single native SQL round-trip instead of
     * the previous SELECT + conditional INSERT/UPDATE pattern.
     */
    @Transactional
    public void saveMessage(String messageId, String body, long timestamp) throws DatabaseException {
        try {
            messageEventRepository.upsertMessage(messageId, body);
            log.info("Message upserted to database: messageId={}", messageId);
        } catch (Exception e) {
            log.error("Failed to save message: messageId={}", messageId, e);
            throw new DatabaseException("Failed to save message", e);
        }
    }

    /**
     * Direct JPQL UPDATE — no prior SELECT required.
     */
    @Transactional
    public void updateMessageStatus(String messageId, String status) throws DatabaseException {
        try {
            LocalDateTime now = LocalDateTime.now();
            int updated;
            if ("PROCESSED".equals(status)) {
                updated = messageEventRepository.updateStatusAndProcessedAtByMessageId(messageId, status, now, now);
            } else {
                updated = messageEventRepository.updateStatusByMessageId(messageId, status, now);
            }
            if (updated == 0) {
                log.warn("Message not found for status update: messageId={}", messageId);
            } else {
                log.info("Updated message status: messageId={}, status={}", messageId, status);
            }
        } catch (Exception e) {
            log.error("Failed to update message status: messageId={}, status={}", messageId, status, e);
            throw new DatabaseException("Failed to update message status", e);
        }
    }

    @Transactional
    public void updateMessageWithKafkaInfo(String messageId, String topic, Integer partition, Long offset) {
        try {
            int updated = messageEventRepository.updateKafkaInfoByMessageId(
                    messageId, topic, partition, offset, LocalDateTime.now());
            if (updated == 0) {
                log.warn("Message not found for Kafka info update: messageId={}", messageId);
            } else {
                log.debug("Updated Kafka info for message: messageId={}", messageId);
            }
        } catch (Exception e) {
            log.error("Failed to update Kafka info: messageId={}", messageId, e);
        }
    }

    @Transactional
    public void updateConsumerInfo(String messageId, String sourceTopic, Integer partition, Long offset, String consumerGroup) {
        try {
            int updated = messageEventRepository.updateConsumerInfoByMessageId(
                    messageId, sourceTopic, partition, offset, consumerGroup, LocalDateTime.now());
            if (updated == 0) {
                log.warn("Message not found for consumer info update: messageId={}", messageId);
            } else {
                log.debug("Updated consumer info for message: messageId={}", messageId);
            }
        } catch (Exception e) {
            log.error("Failed to update consumer info: messageId={}", messageId, e);
        }
    }

    @Transactional
    public void markMessageFailed(String messageId, String errorMessage) {
        try {
            int updated = messageEventRepository.markFailedByMessageId(
                    messageId, errorMessage, LocalDateTime.now());
            if (updated == 0) {
                log.warn("Message not found to mark as failed: messageId={}", messageId);
            } else {
                log.info("Marked message as failed: messageId={}", messageId);
            }
        } catch (Exception e) {
            log.error("Failed to mark message as failed: messageId={}", messageId, e);
        }
    }

    @Transactional
    public void saveDLQMessage(String originalMessageId, String messageBody, String errorMessage,
                               Long failedAtTimestamp, String sourceTopic, Integer partition, Long offset) {
        try {
            DLQMessage dlqMessage = DLQMessage.builder()
                    .originalMessageId(originalMessageId)
                    .messageBody(messageBody)
                    .errorMessage(errorMessage)
                    .failedAtTimestamp(failedAtTimestamp)
                    .sourceTopic(sourceTopic)
                    .partition(partition)
                    .offset(offset)
                    .reprocessed(false)
                    .build();

            dlqMessageRepository.save(dlqMessage);
            log.info("Saved DLQ message: originalMessageId={}", originalMessageId);
        } catch (Exception e) {
            log.error("Failed to save DLQ message: originalMessageId={}", originalMessageId, e);
        }
    }

    public Optional<MessageEvent> findByMessageId(String messageId) {
        return messageEventRepository.findByMessageId(messageId);
    }

    public List<MessageEvent> findByStatus(String status) {
        return messageEventRepository.findByStatus(status);
    }

    public Page<MessageEvent> findByStatus(String status, Pageable pageable) {
        return messageEventRepository.findByStatus(status, pageable);
    }

    public Page<MessageEvent> findByDateRange(LocalDateTime start, LocalDateTime end, Pageable pageable) {
        return messageEventRepository.findByCreatedAtBetween(start, end, pageable);
    }

    public List<MessageEvent> findAllMessages() {
        return messageEventRepository.findAll();
    }

    public List<DLQMessage> findAllDLQMessages() {
        return dlqMessageRepository.findAll();
    }

    public List<DLQMessage> findUnprocessedDLQMessages() {
        return dlqMessageRepository.findUnprocessedDLQMessages();
    }

    public Map<String, Long> getStatusCounts() {
        List<Object[]> results = messageEventRepository.getStatusCounts();
        return results.stream()
                .collect(Collectors.toMap(
                    arr -> (String) arr[0],
                    arr -> (Long) arr[1]
                ));
    }

    public long getTotalMessageCount() {
        return messageEventRepository.count();
    }

    public long getDLQCount() {
        return dlqMessageRepository.count();
    }

    public long getUnprocessedDLQCount() {
        return dlqMessageRepository.countByReprocessed(false);
    }
}
