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
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

@Service
public class RecoveryService {
	private static final Logger log = LoggerFactory.getLogger(RecoveryService.class);
	private static final int RECOVERY_BATCH_SIZE = 100;

	private final JobRunRepository jobRunRepository;
	private final OutboxEventRepository outboxEventRepository;
	private final ObjectMapper objectMapper;
	private final WorkerHeartbeat workerHeartbeat;
	private final SchedulerMetrics metrics;
	private final String topic;

	public RecoveryService(JobRunRepository jobRunRepository, OutboxEventRepository outboxEventRepository,
			ObjectMapper objectMapper, WorkerHeartbeat workerHeartbeat, SchedulerMetrics metrics,
			@Value("${scheduler.kafka.topic:job.due}") String topic) {
		this.jobRunRepository = jobRunRepository;
		this.outboxEventRepository = outboxEventRepository;
		this.objectMapper = objectMapper;
		this.workerHeartbeat = workerHeartbeat;
		this.metrics = metrics;
		this.topic = topic;
	}

	@Transactional
	public int recoverExpiredRuns() {
		Map<Long, JobRun> runsToRecover = new LinkedHashMap<>();
		jobRunRepository.findExpiredRunsForRecovery(RECOVERY_BATCH_SIZE)
				.forEach(run -> runsToRecover.put(run.getId(), run));
		int remainingBatchSize = RECOVERY_BATCH_SIZE - runsToRecover.size();
		if (remainingBatchSize > 0) {
			Set<String> deadWorkerIds = new LinkedHashSet<>();
			List<String> workerIds = jobRunRepository.findRunningWorkerIdsWithValidLease();
			try {
				workerIds.stream()
						.filter(workerId -> !workerHeartbeat.isAlive(workerId))
						.forEach(deadWorkerIds::add);
			} catch (RuntimeException exception) {
				deadWorkerIds.clear();
				log.warn("Worker heartbeat status is unavailable; recovering only lease-expired runs");
			}
			if (!deadWorkerIds.isEmpty()) {
				List<JobRun> deadWorkerRuns = jobRunRepository.findRunsFromWorkersForRecovery(
						new ArrayList<>(deadWorkerIds), remainingBatchSize);
				deadWorkerRuns.forEach(run -> runsToRecover.put(run.getId(), run));
			}
		}
		for (JobRun run : runsToRecover.values()) {
			Job job = run.getJob();
			run.setStatus(JobRunStatus.PENDING);
			metrics.recordRunStatus(JobRunStatus.PENDING);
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
		return runsToRecover.size();
	}
}