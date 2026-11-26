package com.example.scheduler.service;

import com.example.scheduler.domain.ScheduledExecution;
import org.springframework.stereotype.Service;

@Service
public class JobProcessingService {
	private final JobService jobService;
	private final JobExecutor jobExecutor;

	public JobProcessingService(JobService jobService, JobExecutor jobExecutor) {
		this.jobService = jobService;
		this.jobExecutor = jobExecutor;
	}

	public void processDueJobs() {
		for (ScheduledExecution execution : jobService.claimDueJobs()) {
			if (!jobService.markRunRunning(execution.runId())) {
				continue;
			}
			try {
				jobExecutor.execute(execution);
			} catch (RuntimeException exception) {
				String errorMessage = exception instanceof WebhookExecutionException
						? exception.getMessage()
						: "Webhook request failed";
				jobService.markRunFailed(execution.runId(), errorMessage);
				continue;
			}
			jobService.markRunSuccess(execution.runId());
		}
	}
}