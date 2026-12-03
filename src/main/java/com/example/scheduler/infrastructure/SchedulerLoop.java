package com.example.scheduler.infrastructure;

import com.example.scheduler.service.JobProcessingService;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = {"scheduler.kafka.enabled", "scheduler.loop.enabled"},
		havingValue = "true", matchIfMissing = true)
public class SchedulerLoop {
	private final JobProcessingService jobProcessingService;

	public SchedulerLoop(JobProcessingService jobProcessingService) {
		this.jobProcessingService = jobProcessingService;
	}

	@Scheduled(fixedDelay = 1000)
	public void pollDueJobs() {
		jobProcessingService.processDueJobs();
	}
}