package com.example.scheduler.infrastructure;

import com.example.scheduler.domain.JobDueMessage;
import com.example.scheduler.service.JobExecutor;
import com.example.scheduler.service.RunStateService;
import com.example.scheduler.service.WebhookExecutionException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Component;

import java.util.Optional;

@Component
@ConditionalOnProperty(name = "scheduler.kafka.enabled", havingValue = "true", matchIfMissing = true)
public class JobWorker {
	private final RunStateService runStateService;
	private final JobExecutor jobExecutor;
	private final int retryAttempts;

	public JobWorker(RunStateService runStateService, JobExecutor jobExecutor,
			@Value("${scheduler.kafka.retry-attempts:4}") int retryAttempts) {
		this.runStateService = runStateService;
		this.jobExecutor = jobExecutor;
		this.retryAttempts = retryAttempts;
	}

	@RetryableTopic(
			attempts = "${scheduler.kafka.retry-attempts:4}",
			backoff = @Backoff(delay = 2000, multiplier = 2.0),
			autoCreateTopics = "true"
	)
	@KafkaListener(topics = "${scheduler.kafka.topic:job.due}")
	public void process(JobDueMessage message) {
		Optional<Integer> attempt = runStateService.markRunning(message.runId());
		if (attempt.isEmpty()) {
			return;
		}

		try {
			jobExecutor.execute(message);
		} catch (RuntimeException exception) {
			String errorMessage = exception instanceof WebhookExecutionException
					? exception.getMessage()
					: "Webhook request failed";
			if (!runStateService.markFailed(message.runId(), errorMessage)) {
				return;
			}

			long maxAttempts = Math.max(0L, (long) message.maxRetries()) + 1;
			if (attempt.get() >= maxAttempts && attempt.get() < retryAttempts) {
				runStateService.markDead(message.runId(), errorMessage);
				return;
			}
			throw exception;
		}

		runStateService.markSuccess(message.runId());
	}

	@DltHandler
	public void handleDeadLetter(JobDueMessage message) {
		runStateService.markDead(message.runId(), null);
	}
}