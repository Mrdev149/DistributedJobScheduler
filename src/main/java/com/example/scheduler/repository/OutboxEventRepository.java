package com.example.scheduler.repository;

import com.example.scheduler.domain.OutboxEvent;
import com.example.scheduler.domain.OutboxEventStatus;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;

public interface OutboxEventRepository extends JpaRepository<OutboxEvent, Long> {
	long countByStatus(OutboxEventStatus status);
	@Query(value = "SELECT * FROM outbox_event WHERE status = 'NEW' ORDER BY created_at, id " +
			"LIMIT :batchSize FOR UPDATE SKIP LOCKED", nativeQuery = true)
	List<OutboxEvent> claimNewEvents(@Param("batchSize") int batchSize);

	@Modifying
	@Query(value = "UPDATE outbox_event SET status = 'SENT', sent_at = now() " +
			"WHERE id = :eventId AND status = 'NEW'", nativeQuery = true)
	int markSent(@Param("eventId") Long eventId);
}