package com.example.scheduler.infrastructure;

import com.example.scheduler.service.RecoveryService;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "scheduler.kafka.enabled", havingValue = "true", matchIfMissing = true)
public class RecoveryJob {
	private final RecoveryService recoveryService;

	public RecoveryJob(RecoveryService recoveryService) {
		this.recoveryService = recoveryService;
	}

	@Scheduled(fixedDelayString = "${scheduler.recovery.fixed-delay-ms:30000}")
	public void recoverExpiredRuns() {
		recoveryService.recoverExpiredRuns();
	}
}