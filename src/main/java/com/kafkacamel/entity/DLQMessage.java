package com.kafkacamel.entity;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

@Entity
@Table(name = "dlq_messages", indexes = {
    @Index(name = "idx_dlq_created_at", columnList = "created_at"),
    @Index(name = "idx_dlq_original_message_id", columnList = "original_message_id")
})
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class DLQMessage {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "original_message_id", length = 100)
    private String originalMessageId;

    @Column(name = "message_body", columnDefinition = "TEXT", nullable = false)
    private String messageBody;

    @Column(name = "error_message", columnDefinition = "TEXT", nullable = false)
    private String errorMessage;

    @Column(name = "source_topic", length = 100)
    private String sourceTopic;

    @Column(name = "kafka_partition")
    private Integer partition;

    @Column(name = "kafka_offset")
    private Long offset;

    @Column(name = "failed_at", nullable = false)
    private Long failedAtTimestamp;

    @Column(name = "created_at", nullable = false)
    private LocalDateTime createdAt;

    @Column(name = "retry_count")
    private Integer retryCount;

    @Column(name = "reprocessed")
    private Boolean reprocessed;

    @PrePersist
    protected void onCreate() {
        createdAt = LocalDateTime.now();
        if (reprocessed == null) {
            reprocessed = false;
        }
        if (retryCount == null) {
            retryCount = 0;
        }
    }
}
