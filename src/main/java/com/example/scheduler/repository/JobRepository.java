package com.example.scheduler.repository;

import com.example.scheduler.domain.Job;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.List;

public interface JobRepository extends JpaRepository<Job, Long> {
	List<Job> findAllByTenantIdOrderByCreatedAtDesc(String tenantId);

	@Query(value = "SELECT now()", nativeQuery = true)
	Instant databaseNow();

	@Query(value = "SELECT * FROM job WHERE status = 'ACTIVE' AND next_run_at <= now() " +
			"ORDER BY next_run_at, id LIMIT :batchSize FOR UPDATE SKIP LOCKED", nativeQuery = true)
	List<Job> claimDueJobs(@Param("batchSize") int batchSize);
}