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
	@Query(value = "UPDATE job_run SET status = 'RUNNING', started_at = now() " +
			"WHERE id = :runId AND status = 'PENDING'", nativeQuery = true)
	int markRunning(@Param("runId") Long runId);

	@Modifying
	@Query(value = "UPDATE job_run SET status = 'SUCCESS', finished_at = now(), error_message = NULL " +
			"WHERE id = :runId AND status = 'RUNNING'", nativeQuery = true)
	int markSuccess(@Param("runId") Long runId);

	@Modifying
	@Query(value = "UPDATE job_run SET status = 'FAILED', finished_at = now(), error_message = :errorMessage " +
			"WHERE id = :runId AND status = 'RUNNING'", nativeQuery = true)
	int markFailed(@Param("runId") Long runId, @Param("errorMessage") String errorMessage);
}