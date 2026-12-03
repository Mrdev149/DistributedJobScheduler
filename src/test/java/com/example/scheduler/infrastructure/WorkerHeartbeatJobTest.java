package com.example.scheduler.infrastructure;

import com.example.scheduler.service.RunStateService;
import com.example.scheduler.service.WorkerHeartbeat;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.QueryTimeoutException;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class WorkerHeartbeatJobTest {
	@Mock
	private RunStateService runStateService;

	@Mock
	private WorkerHeartbeat workerHeartbeat;

	@Test
	void doesNotThrowWhenRedisHeartbeatFails() {
		when(runStateService.workerId()).thenReturn("worker-id");
		doThrow(new QueryTimeoutException("Redis unavailable")).when(workerHeartbeat).heartbeat("worker-id");
		WorkerHeartbeatJob heartbeatJob = new WorkerHeartbeatJob(runStateService, workerHeartbeat);

		assertDoesNotThrow(heartbeatJob::publishHeartbeat);
	}
}