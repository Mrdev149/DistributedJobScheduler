package com.example.scheduler.service;

import com.example.scheduler.domain.Job;
import com.example.scheduler.domain.JobDueMessage;
import com.example.scheduler.domain.JobRun;
import com.example.scheduler.domain.JobRunStatus;
import com.example.scheduler.domain.OutboxEvent;
import com.example.scheduler.domain.OutboxEventStatus;
import com.example.scheduler.repository.JobRunRepository;
import com.example.scheduler.repository.OutboxEventRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

@Service
public class RecoveryService {
	private static final int RECOVERY_BATCH_SIZE = 100;

	private final JobRunRepository jobRunRepository;
	private final OutboxEventRepository outboxEventRepository;
	private final ObjectMapper objectMapper;
	private final String topic;

	public RecoveryService(JobRunRepository jobRunRepository, OutboxEventRepository outboxEventRepository,
			ObjectMapper objectMapper, @Value("${scheduler.kafka.topic:job.due}") String topic) {
		this.jobRunRepository = jobRunRepository;
		this.outboxEventRepository = outboxEventRepository;
		this.objectMapper = objectMapper;
		this.topic = topic;
	}

	@Transactional
	public int recoverExpiredRuns() {
		List<JobRun> expiredRuns = jobRunRepository.findExpiredRunsForRecovery(RECOVERY_BATCH_SIZE);
		for (JobRun run : expiredRuns) {
			Job job = run.getJob();
			run.setStatus(JobRunStatus.PENDING);
			run.setStartedAt(null);
			run.setLeaseExpiresAt(null);
			run.setWorkerId(null);

			JobDueMessage message = new JobDueMessage(run.getId(), job.getId(), job.getTargetUrl(),
					job.getPayload(), job.getTimeoutSeconds(), job.getMaxRetries());
			OutboxEvent event = new OutboxEvent();
			event.setAggregateId(job.getId());
			event.setTopic(topic);
			event.setMessageKey(job.getId().toString());
			event.setPayload(objectMapper.valueToTree(message));
			event.setStatus(OutboxEventStatus.NEW);
			outboxEventRepository.save(event);
		}
		return expiredRuns.size();
	}
}