package com.example.scheduler.service;

import com.example.scheduler.domain.Job;
import com.example.scheduler.domain.JobRun;
import com.example.scheduler.domain.JobRunStatus;
import com.example.scheduler.domain.JobStatus;
import com.example.scheduler.domain.ScheduleType;
import com.example.scheduler.domain.ScheduledExecution;
import com.example.scheduler.dto.CreateJobRequest;
import com.example.scheduler.dto.JobResponse;
import com.example.scheduler.dto.JobRunResponse;
import com.example.scheduler.exception.ConflictException;
import com.example.scheduler.exception.InvalidJobRequestException;
import com.example.scheduler.exception.ResourceNotFoundException;
import com.example.scheduler.repository.JobRepository;
import com.example.scheduler.repository.JobRunRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;

@Service
public class JobService {
	private static final int CLAIM_BATCH_SIZE = 100;
	private static final int MAX_ERROR_MESSAGE_LENGTH = 2000;

	private final JobRepository jobRepository;
	private final JobRunRepository jobRunRepository;

	public JobService(JobRepository jobRepository, JobRunRepository jobRunRepository) {
		this.jobRepository = jobRepository;
		this.jobRunRepository = jobRunRepository;
	}

	@Transactional
	public JobResponse createJob(CreateJobRequest request) {
		Instant databaseNow = jobRepository.databaseNow();
		if (request.scheduleType() == ScheduleType.ONCE) {
			if (request.runAt() == null || !request.runAt().isAfter(databaseNow)) {
				throw new InvalidJobRequestException("runAt must be in the future for ONCE jobs");
			}
		} else if (request.scheduleType() == ScheduleType.FIXED_RATE) {
			if (request.intervalSeconds() == null || request.intervalSeconds() < 5) {
				throw new InvalidJobRequestException("intervalSeconds must be at least 5 for FIXED_RATE jobs");
			}
		} else {
			throw new InvalidJobRequestException("CRON schedules are not supported in Phase 1");
		}

		Job job = new Job();
		job.setTenantId(request.tenantId().trim());
		job.setName(request.name().trim());
		job.setScheduleType(request.scheduleType());
		job.setRunAt(request.runAt());
		job.setIntervalSeconds(request.intervalSeconds());
		job.setCronExpression(request.cronExpression());
		job.setTargetUrl(request.targetUrl().trim());
		job.setPayload(request.payload());
		job.setStatus(JobStatus.ACTIVE);
		job.setNextRunAt(request.scheduleType() == ScheduleType.ONCE ? request.runAt() : databaseNow);
		job.setMaxRetries(request.maxRetries() == null ? 3 : request.maxRetries());
		job.setTimeoutSeconds(request.timeoutSeconds() == null ? 30 : request.timeoutSeconds());
		job.setCreatedAt(databaseNow);
		return toJobResponse(jobRepository.save(job));
	}

	@Transactional(readOnly = true)
	public JobResponse getJob(long id) {
		return toJobResponse(findJob(id));
	}

	@Transactional(readOnly = true)
	public List<JobResponse> getJobsByTenant(String tenantId) {
		return jobRepository.findAllByTenantIdOrderByCreatedAtDesc(tenantId)
				.stream()
				.map(JobService::toJobResponse)
				.toList();
	}

	@Transactional
	public JobResponse pauseJob(long id) {
		Job job = findJob(id);
		if (job.getStatus() != JobStatus.ACTIVE) {
			throw new ConflictException("Only ACTIVE jobs can be paused");
		}
		job.setStatus(JobStatus.PAUSED);
		return toJobResponse(job);
	}

	@Transactional
	public JobResponse resumeJob(long id) {
		Job job = findJob(id);
		if (job.getStatus() != JobStatus.PAUSED) {
			throw new ConflictException("Only PAUSED jobs can be resumed");
		}
		job.setStatus(JobStatus.ACTIVE);
		return toJobResponse(job);
	}

	@Transactional
	public void cancelJob(long id) {
		Job job = findJob(id);
		if (job.getStatus() != JobStatus.ACTIVE && job.getStatus() != JobStatus.PAUSED) {
			throw new ConflictException("Only ACTIVE or PAUSED jobs can be cancelled");
		}
		job.setStatus(JobStatus.CANCELLED);
	}

	@Transactional(readOnly = true)
	public List<JobRunResponse> getJobRuns(long jobId) {
		if (!jobRepository.existsById(jobId)) {
			throw new ResourceNotFoundException("Job " + jobId + " was not found");
		}
		return jobRunRepository.findAllForJob(jobId).stream()
				.map(JobService::toJobRunResponse)
				.toList();
	}

	@Transactional
	public List<ScheduledExecution> claimDueJobs() {
		List<Job> dueJobs = jobRepository.findDueJobs(CLAIM_BATCH_SIZE);
		return dueJobs.stream().map(job -> {
			Instant scheduledFor = job.getNextRunAt();
			JobRun run = new JobRun();
			run.setJob(job);
			run.setScheduledFor(scheduledFor);
			run.setStatus(JobRunStatus.PENDING);
			run.setAttempt(1);
			JobRun savedRun = jobRunRepository.save(run);

			if (job.getScheduleType() == ScheduleType.ONCE) {
				job.setStatus(JobStatus.COMPLETED);
			} else {
				job.setNextRunAt(scheduledFor.plusSeconds(job.getIntervalSeconds()));
			}
			return new ScheduledExecution(savedRun.getId(), job.getId(), job.getTargetUrl(),
					job.getPayload(), job.getTimeoutSeconds());
		}).toList();
	}

	@Transactional
	public boolean markRunRunning(long runId) {
		return jobRunRepository.markRunning(runId) == 1;
	}

	@Transactional
	public void markRunSuccess(long runId) {
		jobRunRepository.markSuccess(runId);
	}

	@Transactional
	public void markRunFailed(long runId, String errorMessage) {
		String safeMessage = errorMessage == null ? "Webhook request failed" : errorMessage;
		if (safeMessage.length() > MAX_ERROR_MESSAGE_LENGTH) {
			safeMessage = safeMessage.substring(0, MAX_ERROR_MESSAGE_LENGTH);
		}
		jobRunRepository.markFailed(runId, safeMessage);
	}

	private Job findJob(long id) {
		return jobRepository.findById(id)
				.orElseThrow(() -> new ResourceNotFoundException("Job " + id + " was not found"));
	}

	private static JobResponse toJobResponse(Job job) {
		return new JobResponse(job.getId(), job.getTenantId(), job.getName(), job.getScheduleType(),
				job.getRunAt(), job.getIntervalSeconds(), job.getCronExpression(), job.getTargetUrl(),
				job.getPayload(), job.getStatus(), job.getNextRunAt(), job.getMaxRetries(),
				job.getTimeoutSeconds(), job.getCreatedAt());
	}

	private static JobRunResponse toJobRunResponse(JobRun run) {
		return new JobRunResponse(run.getId(), run.getJob().getId(), run.getScheduledFor(),
				run.getStartedAt(), run.getFinishedAt(), run.getStatus(), run.getAttempt(), run.getErrorMessage());
	}
}