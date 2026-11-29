package com.example.scheduler.infrastructure;

import com.example.scheduler.domain.JobDueMessage;
import com.example.scheduler.service.JobExecutor;
import com.example.scheduler.service.RunStateService;
import com.example.scheduler.service.WebhookExecutionException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class JobWorkerTest {
	@Mock
	private RunStateService runStateService;

	@Mock
	private JobExecutor jobExecutor;

	private JobWorker jobWorker;

	@BeforeEach
	void setUp() {
		jobWorker = new JobWorker(runStateService, jobExecutor, 4);
	}

	@Test
	void successfulExecutionMarksTheRunSuccessful() {
		JobDueMessage message = message(3);
		when(runStateService.markRunning(10L)).thenReturn(Optional.of(1));

		jobWorker.process(message);

		verify(jobExecutor).execute(message);
		verify(runStateService).markSuccess(10L);
	}

	@Test
	void failedExecutionIsRecordedAndRetried() {
		JobDueMessage message = message(3);
		when(runStateService.markRunning(10L)).thenReturn(Optional.of(1));
		when(runStateService.markFailed(10L, "Webhook returned HTTP 503")).thenReturn(true);
		doThrow(new WebhookExecutionException("Webhook returned HTTP 503")).when(jobExecutor).execute(message);

		assertThrows(WebhookExecutionException.class, () -> jobWorker.process(message));

		verify(runStateService).markFailed(10L, "Webhook returned HTTP 503");
		verify(runStateService, never()).markDead(10L, "Webhook returned HTTP 503");
	}

	@Test
	void finalKafkaAttemptIsSentToTheDeadLetterHandler() {
		JobDueMessage message = message(3);
		when(runStateService.markRunning(10L)).thenReturn(Optional.of(4));
		when(runStateService.markFailed(10L, "Webhook returned HTTP 503")).thenReturn(true);
		doThrow(new WebhookExecutionException("Webhook returned HTTP 503")).when(jobExecutor).execute(message);

		assertThrows(WebhookExecutionException.class, () -> jobWorker.process(message));

		verify(runStateService).markFailed(10L, "Webhook returned HTTP 503");
		verify(runStateService, never()).markDead(10L, "Webhook returned HTTP 503");
		jobWorker.handleDeadLetter(message);
		verify(runStateService).markDead(10L, null);
	}

	@Test
	void duplicateMessageDoesNotExecuteTheWebhook() {
		JobDueMessage message = message(3);
		when(runStateService.markRunning(10L)).thenReturn(Optional.empty());

		jobWorker.process(message);

		verify(jobExecutor, never()).execute(message);
	}

	@Test
	void jobWithNoRetriesIsMarkedDeadAfterItsFirstFailure() {
		JobDueMessage message = message(0);
		when(runStateService.markRunning(10L)).thenReturn(Optional.of(1));
		when(runStateService.markFailed(10L, "Webhook returned HTTP 503")).thenReturn(true);
		doThrow(new WebhookExecutionException("Webhook returned HTTP 503")).when(jobExecutor).execute(message);

		jobWorker.process(message);

		verify(runStateService).markDead(10L, "Webhook returned HTTP 503");
	}

	@Test
	void deadLetterHandlerMarksRunDeadAndPreservesItsLastError() {
		jobWorker.handleDeadLetter(message(3));

		verify(runStateService).markDead(10L, null);
	}

	private static JobDueMessage message(int maxRetries) {
		return new JobDueMessage(10L, 20L, "https://example.test/hook", "{}", 30, maxRetries);
	}
}