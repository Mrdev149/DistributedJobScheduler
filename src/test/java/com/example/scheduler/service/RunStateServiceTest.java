package com.example.scheduler.service;

import com.example.scheduler.repository.JobRunRepository;
import com.example.scheduler.domain.JobRunStatus;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class RunStateServiceTest {
	@Mock
	private JobRunRepository jobRunRepository;

	@Mock
	private SchedulerMetrics schedulerMetrics;

	@Test
	void generatedWorkerIdIsStablePerInstanceAndWrittenByConditionalUpdate() {
		RunStateService firstInstance = new RunStateService(jobRunRepository, schedulerMetrics, "", 300);
		RunStateService secondInstance = new RunStateService(jobRunRepository, schedulerMetrics, "", 300);
		when(jobRunRepository.markRunning(anyLong(), anyString(), anyInt())).thenReturn(1);
		when(jobRunRepository.findAttempt(anyLong())).thenReturn(1);

		assertEquals(Optional.of(1), firstInstance.markRunning(1L));
		assertEquals(Optional.of(1), firstInstance.markRunning(2L));
		assertEquals(Optional.of(1), secondInstance.markRunning(3L));

		ArgumentCaptor<String> workerIds = ArgumentCaptor.forClass(String.class);
		verify(jobRunRepository, times(3)).markRunning(anyLong(), workerIds.capture(), anyInt());
		assertEquals(workerIds.getAllValues().get(0), workerIds.getAllValues().get(1));
		assertNotEquals(workerIds.getAllValues().get(0), workerIds.getAllValues().get(2));
		verify(jobRunRepository, times(3)).findAttempt(anyLong());
		verify(schedulerMetrics, times(3)).recordRunStatus(JobRunStatus.RUNNING);
	}

	@Test
	void doesNotReadAttemptWhenConditionalUpdateDidNotClaimRun() {
		RunStateService runStateService = new RunStateService(jobRunRepository, schedulerMetrics, "worker-one", 300);
		when(jobRunRepository.markRunning(1L, "worker-one", 300)).thenReturn(0);

		assertEquals(Optional.empty(), runStateService.markRunning(1L));

		verify(jobRunRepository, never()).findAttempt(anyLong());
	}
}