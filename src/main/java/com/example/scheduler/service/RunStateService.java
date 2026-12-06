package com.example.scheduler.service;

import com.example.scheduler.domain.JobRunStatus;
import com.example.scheduler.repository.JobRunRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Optional;
import java.util.UUID;

@Service
public class RunStateService {
	private static final Logger log = LoggerFactory.getLogger(RunStateService.class);
	private static final int MAX_ERROR_MESSAGE_LENGTH = 2000;

	private final JobRunRepository jobRunRepository;
	private final SchedulerMetrics metrics;
	private final String workerId;
	private final int leaseSeconds;

	public RunStateService(JobRunRepository jobRunRepository, SchedulerMetrics metrics,
			@Value("${scheduler.worker.id:}") String workerId,
			@Value("${scheduler.worker.lease-seconds:300}") int leaseSeconds) {
		this.jobRunRepository = jobRunRepository;
		this.metrics = metrics;
		this.workerId = workerId == null || workerId.isBlank() ? UUID.randomUUID().toString() : workerId;
		this.leaseSeconds = leaseSeconds;
		log.info("Scheduler worker ID: {}", this.workerId);
	}

	@Transactional
	public Optional<Integer> markRunning(long runId) {
		if (jobRunRepository.markRunning(runId, workerId, leaseSeconds) != 1) {
			return Optional.empty();
		}
		metrics.recordRunStatus(JobRunStatus.RUNNING);
		return Optional.ofNullable(jobRunRepository.findAttempt(runId));
	}

	public String workerId() {
		return workerId;
	}

	@Transactional
	public boolean markSuccess(long runId) {
		boolean updated = jobRunRepository.markSuccess(runId) == 1;
		if (updated) {
			metrics.recordRunStatus(JobRunStatus.SUCCESS);
		}
		return updated;
	}

	@Transactional
	public boolean markFailed(long runId, String errorMessage) {
		boolean updated = jobRunRepository.markFailed(runId, safeErrorMessage(errorMessage)) == 1;
		if (updated) {
			metrics.recordRunStatus(JobRunStatus.FAILED);
		}
		return updated;
	}

	@Transactional
	public boolean markDead(long runId, String errorMessage) {
		boolean updated = jobRunRepository.markDead(runId,
				errorMessage == null ? null : safeErrorMessage(errorMessage)) == 1;
		if (updated) {
			metrics.recordRunStatus(JobRunStatus.DEAD);
		}
		return updated;
	}

	private static String safeErrorMessage(String errorMessage) {
		String message = errorMessage == null ? "Webhook request failed" : errorMessage;
		return message.length() > MAX_ERROR_MESSAGE_LENGTH
				? message.substring(0, MAX_ERROR_MESSAGE_LENGTH)
				: message;
	}
}