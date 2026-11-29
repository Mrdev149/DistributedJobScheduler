package com.example.scheduler.service;

import com.example.scheduler.domain.JobDueMessage;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;

@Service
@ConditionalOnProperty(name = "scheduler.kafka.enabled", havingValue = "true", matchIfMissing = true)
public class JobProcessingService {
	private final ClaimService claimService;
	private final JobPublisher jobPublisher;

	public JobProcessingService(ClaimService claimService, JobPublisher jobPublisher) {
		this.claimService = claimService;
		this.jobPublisher = jobPublisher;
	}

	public void processDueJobs() {
		for (JobDueMessage message : claimService.claimDueJobs()) {
			jobPublisher.publish(message);
		}
	}
}