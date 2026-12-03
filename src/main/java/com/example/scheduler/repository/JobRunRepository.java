package com.example.scheduler.repository;

import com.example.scheduler.domain.JobRun;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;

public interface JobRunRepository extends JpaRepository<JobRun, Long> {
	@Query("SELECT run FROM JobRun run WHERE run.job.id = :jobId ORDER BY run.scheduledFor DESC, run.id DESC")
	List<JobRun> findAllForJob(@Param("jobId") Long jobId);

	@Modifying
	@Query(value = "UPDATE job_run SET status = 'RUNNING', started_at = now(), finished_at = NULL, " +
			"attempt = CASE WHEN status = 'FAILED' THEN attempt + 1 ELSE attempt END, " +
			"worker_id = :workerId, lease_expires_at = now() + (:leaseSeconds * interval '1 second') " +
			"WHERE id = :runId AND status IN ('PENDING', 'FAILED')", nativeQuery = true)
	int markRunning(@Param("runId") Long runId, @Param("workerId") String workerId,
			@Param("leaseSeconds") int leaseSeconds);

	@Query(value = "SELECT attempt FROM job_run WHERE id = :runId", nativeQuery = true)
	Integer findAttempt(@Param("runId") Long runId);

	@Query(value = "SELECT * FROM job_run WHERE status = 'RUNNING' AND lease_expires_at <= now() " +
			"ORDER BY lease_expires_at, id LIMIT :batchSize FOR UPDATE SKIP LOCKED", nativeQuery = true)
	List<JobRun> findExpiredRunsForRecovery(@Param("batchSize") int batchSize);

	@Query(value = "SELECT DISTINCT worker_id FROM job_run WHERE status = 'RUNNING' " +
			"AND worker_id IS NOT NULL AND lease_expires_at > now()", nativeQuery = true)
	List<String> findRunningWorkerIdsWithValidLease();

	@Query(value = "SELECT * FROM job_run WHERE status = 'RUNNING' AND lease_expires_at > now() " +
			"AND worker_id IN (:workerIds) ORDER BY lease_expires_at, id LIMIT :batchSize FOR UPDATE SKIP LOCKED",
			nativeQuery = true)
	List<JobRun> findRunsFromWorkersForRecovery(@Param("workerIds") List<String> workerIds,
			@Param("batchSize") int batchSize);

	@Modifying
	@Query(value = "UPDATE job_run SET status = 'SUCCESS', finished_at = now(), lease_expires_at = NULL, error_message = NULL " +
			"WHERE id = :runId AND status = 'RUNNING'", nativeQuery = true)
	int markSuccess(@Param("runId") Long runId);

	@Modifying
	@Query(value = "UPDATE job_run SET status = 'FAILED', finished_at = now(), lease_expires_at = NULL, error_message = :errorMessage " +
			"WHERE id = :runId AND status = 'RUNNING'", nativeQuery = true)
	int markFailed(@Param("runId") Long runId, @Param("errorMessage") String errorMessage);

	@Modifying
	@Query(value = "UPDATE job_run SET status = 'DEAD', finished_at = now(), lease_expires_at = NULL, " +
			"error_message = COALESCE(CAST(:errorMessage AS text), error_message) " +
			"WHERE id = :runId AND status IN ('FAILED', 'RUNNING')", nativeQuery = true)
	int markDead(@Param("runId") Long runId, @Param("errorMessage") String errorMessage);
}