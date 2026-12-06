package com.example.scheduler.service;

import com.example.scheduler.domain.Job;
import com.example.scheduler.domain.JobDueMessage;
import com.example.scheduler.domain.JobRun;
import com.example.scheduler.domain.JobRunStatus;
import com.example.scheduler.domain.JobStatus;
import com.example.scheduler.domain.OutboxEvent;
import com.example.scheduler.domain.OutboxEventStatus;
import com.example.scheduler.domain.ScheduleType;
import com.example.scheduler.repository.JobRepository;
import com.example.scheduler.repository.JobRunRepository;
import com.example.scheduler.repository.OutboxEventRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

@Service
public class ClaimService {
	private static final int CLAIM_BATCH_SIZE = 100;

	private final JobRepository jobRepository;
	private final JobRunRepository jobRunRepository;
	private final OutboxEventRepository outboxEventRepository;
	private final ObjectMapper objectMapper;
	private final String topic;
	private final SchedulerMetrics metrics;

	public ClaimService(JobRepository jobRepository, JobRunRepository jobRunRepository,
			OutboxEventRepository outboxEventRepository, ObjectMapper objectMapper,
			@Value("${scheduler.kafka.topic:job.due}") String topic, SchedulerMetrics metrics) {
		this.jobRepository = jobRepository;
		this.jobRunRepository = jobRunRepository;
		this.outboxEventRepository = outboxEventRepository;
		this.objectMapper = objectMapper;
		this.topic = topic;
		this.metrics = metrics;
	}

	@Transactional
	public int claimDueJobs() {
		long startedAt = System.nanoTime();
		try {
			List<Job> dueJobs = jobRepository.claimDueJobs(CLAIM_BATCH_SIZE);
			dueJobs.forEach(job -> {
				Instant scheduledFor = job.getNextRunAt();
				JobRun run = new JobRun();
				run.setJob(job);
				run.setScheduledFor(scheduledFor);
				run.setStatus(JobRunStatus.PENDING);
				run.setAttempt(1);
				JobRun savedRun = jobRunRepository.save(run);
				metrics.recordRunStatus(JobRunStatus.PENDING);

				if (job.getScheduleType() == ScheduleType.ONCE) {
					job.setStatus(JobStatus.COMPLETED);
				} else {
					job.setNextRunAt(scheduledFor.plusSeconds(job.getIntervalSeconds()));
				}
				JobDueMessage message = new JobDueMessage(savedRun.getId(), job.getId(), job.getTargetUrl(),
						job.getPayload(), job.getTimeoutSeconds(), job.getMaxRetries());
				OutboxEvent event = new OutboxEvent();
				event.setAggregateId(job.getId());
				event.setTopic(topic);
				event.setMessageKey(job.getId().toString());
				event.setPayload(objectMapper.valueToTree(message));
				event.setStatus(OutboxEventStatus.NEW);
				outboxEventRepository.save(event);
			});
			return dueJobs.size();
		} finally {
			metrics.recordClaimLatency(Duration.ofNanos(System.nanoTime() - startedAt));
		}
	}
}