package com.kafkacamel.repository;

import com.kafkacamel.entity.DLQMessage;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.stereotype.Repository;

import java.time.LocalDateTime;
import java.util.List;

@Repository
public interface DLQMessageRepository extends JpaRepository<DLQMessage, Long> {

    List<DLQMessage> findByReprocessed(Boolean reprocessed);

    Page<DLQMessage> findByReprocessed(Boolean reprocessed, Pageable pageable);

    List<DLQMessage> findByCreatedAtBetween(LocalDateTime start, LocalDateTime end);

    long countByReprocessed(Boolean reprocessed);

    @Query("SELECT d FROM DLQMessage d WHERE d.reprocessed = false ORDER BY d.createdAt DESC")
    List<DLQMessage> findUnprocessedDLQMessages();
}
