package com.example.scheduler.service;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;

@Service
@ConditionalOnProperty(name = "scheduler.kafka.enabled", havingValue = "true", matchIfMissing = true)
public class JobProcessingService {
	private final ClaimService claimService;

	public JobProcessingService(ClaimService claimService) {
		this.claimService = claimService;
	}

	public void processDueJobs() {
		claimService.claimDueJobs();
	}
}