package com.example.scheduler.service;

import com.example.scheduler.domain.Job;
import com.example.scheduler.domain.JobDueMessage;
import com.example.scheduler.domain.JobRun;
import com.example.scheduler.domain.JobRunStatus;
import com.example.scheduler.domain.JobStatus;
import com.example.scheduler.domain.ScheduleType;
import com.example.scheduler.repository.JobRepository;
import com.example.scheduler.repository.JobRunRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;

@Service
public class ClaimService {
	private static final int CLAIM_BATCH_SIZE = 100;

	private final JobRepository jobRepository;
	private final JobRunRepository jobRunRepository;

	public ClaimService(JobRepository jobRepository, JobRunRepository jobRunRepository) {
		this.jobRepository = jobRepository;
		this.jobRunRepository = jobRunRepository;
	}

	@Transactional
	public List<JobDueMessage> claimDueJobs() {
		List<Job> dueJobs = jobRepository.claimDueJobs(CLAIM_BATCH_SIZE);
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
			return new JobDueMessage(savedRun.getId(), job.getId(), job.getTargetUrl(),
					job.getPayload(), job.getTimeoutSeconds(), job.getMaxRetries());
		}).toList();
	}
}