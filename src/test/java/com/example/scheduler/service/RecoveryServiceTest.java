package com.example.scheduler.service;

import com.example.scheduler.domain.Job;
import com.example.scheduler.domain.JobRun;
import com.example.scheduler.domain.JobRunStatus;
import com.example.scheduler.repository.JobRunRepository;
import com.example.scheduler.repository.OutboxEventRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.QueryTimeoutException;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class RecoveryServiceTest {
	@Mock
	private JobRunRepository jobRunRepository;

	@Mock
	private OutboxEventRepository outboxEventRepository;

	@Mock
	private WorkerHeartbeat workerHeartbeat;

	@Mock
	private SchedulerMetrics schedulerMetrics;

	@Test
	void heartbeatLookupFailureFallsBackToLeaseExpiryOnly() {
		JobRun expiredRun = expiredRun();
		when(jobRunRepository.findExpiredRunsForRecovery(100)).thenReturn(List.of(expiredRun));
		when(jobRunRepository.findRunningWorkerIdsWithValidLease()).thenReturn(List.of("valid-lease-worker"));
		when(workerHeartbeat.isAlive("valid-lease-worker"))
				.thenThrow(new QueryTimeoutException("Redis unavailable"));
		RecoveryService recoveryService = new RecoveryService(jobRunRepository, outboxEventRepository,
				new ObjectMapper(), workerHeartbeat, schedulerMetrics, "job.due");

		assertEquals(1, recoveryService.recoverExpiredRuns());

		assertEquals(JobRunStatus.PENDING, expiredRun.getStatus());
		verify(jobRunRepository, never()).findRunsFromWorkersForRecovery(anyList(), anyInt());
		verify(outboxEventRepository).save(any());
	}

	private static JobRun expiredRun() {
		Job job = new Job();
		job.setId(20L);
		job.setTargetUrl("https://example.test/hook");
		job.setPayload("{}");
		job.setTimeoutSeconds(30);
		job.setMaxRetries(3);

		JobRun run = new JobRun();
		run.setId(10L);
		run.setJob(job);
		run.setStatus(JobRunStatus.RUNNING);
		return run;
	}
}