package com.example.scheduler.service;

import com.example.scheduler.domain.ScheduledExecution;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.List;

import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class JobProcessingServiceTest {
	@Mock
	private JobService jobService;

	@Mock
	private JobExecutor jobExecutor;

	@InjectMocks
	private JobProcessingService jobProcessingService;

	@Test
	void executesAndMarksAClaimedRunSuccessful() {
		ScheduledExecution execution = new ScheduledExecution(10L, 20L, "https://example.test/hook", "{}", 30);
		when(jobService.claimDueJobs()).thenReturn(List.of(execution));
		when(jobService.markRunRunning(10L)).thenReturn(true);

		jobProcessingService.processDueJobs();

		verify(jobExecutor).execute(execution);
		verify(jobService).markRunSuccess(10L);
	}

	@Test
	void recordsFailureWhenWebhookExecutionThrows() {
		ScheduledExecution execution = new ScheduledExecution(10L, 20L, "https://example.test/hook", "{}", 30);
		when(jobService.claimDueJobs()).thenReturn(List.of(execution));
		when(jobService.markRunRunning(10L)).thenReturn(true);
		doThrow(new WebhookExecutionException("Webhook returned HTTP 503"))
				.when(jobExecutor).execute(execution);

		jobProcessingService.processDueJobs();

		verify(jobService).markRunFailed(10L, "Webhook returned HTTP 503");
		verify(jobService, never()).markRunSuccess(10L);
	}

	@Test
	void skipsExecutionWhenRunCanNoLongerBeStarted() {
		ScheduledExecution execution = new ScheduledExecution(10L, 20L, "https://example.test/hook", "{}", 30);
		when(jobService.claimDueJobs()).thenReturn(List.of(execution));
		when(jobService.markRunRunning(10L)).thenReturn(false);

		jobProcessingService.processDueJobs();

		verify(jobExecutor, never()).execute(execution);
	}
}