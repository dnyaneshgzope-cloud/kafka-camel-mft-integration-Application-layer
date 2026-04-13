package com.kafkacamel.repository;

import com.kafkacamel.entity.MessageEvent;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;

@Repository
public interface MessageEventRepository extends JpaRepository<MessageEvent, Long> {

    Optional<MessageEvent> findByMessageId(String messageId);

    List<MessageEvent> findByMessageIdOrderByCreatedAtDesc(String messageId);

    List<MessageEvent> findByStatus(String status);

    Page<MessageEvent> findByStatus(String status, Pageable pageable);

    Page<MessageEvent> findByCreatedAtBetween(LocalDateTime start, LocalDateTime end, Pageable pageable);

    @Query("SELECT m FROM MessageEvent m WHERE m.status = :status AND m.createdAt >= :since ORDER BY m.createdAt DESC")
    List<MessageEvent> findRecentByStatus(@Param("status") String status, @Param("since") LocalDateTime since);

    long countByStatus(String status);

    @Query("SELECT m.status, COUNT(m) FROM MessageEvent m GROUP BY m.status")
    List<Object[]> getStatusCounts();

    // ── Direct-update queries: avoid extra SELECT before UPDATE ──────────────

    /** General status update — does NOT touch processedAt. */
    @Modifying
    @Query("UPDATE MessageEvent m SET m.status = :status, m.updatedAt = :now WHERE m.messageId = :messageId")
    int updateStatusByMessageId(@Param("messageId") String messageId,
                                @Param("status") String status,
                                @Param("now") LocalDateTime now);

    /** Status update that also stamps processedAt (used for PROCESSED state). */
    @Modifying
    @Query("UPDATE MessageEvent m SET m.status = :status, m.processedAt = :processedAt, m.updatedAt = :now WHERE m.messageId = :messageId")
    int updateStatusAndProcessedAtByMessageId(@Param("messageId") String messageId,
                                              @Param("status") String status,
                                              @Param("processedAt") LocalDateTime processedAt,
                                              @Param("now") LocalDateTime now);

    @Modifying
    @Query("UPDATE MessageEvent m SET m.topic = :topic, m.partition = :partition, m.offset = :offset, m.updatedAt = :now WHERE m.messageId = :messageId")
    int updateKafkaInfoByMessageId(@Param("messageId") String messageId,
                                   @Param("topic") String topic,
                                   @Param("partition") Integer partition,
                                   @Param("offset") Long offset,
                                   @Param("now") LocalDateTime now);

    @Modifying
    @Query("UPDATE MessageEvent m SET m.sourceTopic = :sourceTopic, m.partition = :partition, m.offset = :offset, m.consumerGroup = :consumerGroup, m.updatedAt = :now WHERE m.messageId = :messageId")
    int updateConsumerInfoByMessageId(@Param("messageId") String messageId,
                                      @Param("sourceTopic") String sourceTopic,
                                      @Param("partition") Integer partition,
                                      @Param("offset") Long offset,
                                      @Param("consumerGroup") String consumerGroup,
                                      @Param("now") LocalDateTime now);

    @Modifying
    @Query("UPDATE MessageEvent m SET m.status = 'FAILED', m.errorMessage = :errorMessage, m.retryCount = m.retryCount + 1, m.updatedAt = :now WHERE m.messageId = :messageId")
    int markFailedByMessageId(@Param("messageId") String messageId,
                              @Param("errorMessage") String errorMessage,
                              @Param("now") LocalDateTime now);

    /** Native upsert: single round-trip instead of SELECT + INSERT/UPDATE. */
    @Modifying
    @Query(nativeQuery = true, value =
        "INSERT INTO message_events (message_id, message_body, status, created_at, updated_at, retry_count) " +
        "VALUES (:messageId, :messageBody, 'CREATED', NOW(), NOW(), 0) " +
        "ON CONFLICT (message_id) DO UPDATE " +
        "SET message_body = EXCLUDED.message_body, updated_at = NOW()")
    void upsertMessage(@Param("messageId") String messageId,
                       @Param("messageBody") String messageBody);
}
