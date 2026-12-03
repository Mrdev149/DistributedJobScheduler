package com.example.scheduler.infrastructure;

import com.example.scheduler.service.RunStateService;
import com.example.scheduler.service.WorkerHeartbeat;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class WorkerHeartbeatJob {
	private static final Logger log = LoggerFactory.getLogger(WorkerHeartbeatJob.class);

	private final RunStateService runStateService;
	private final WorkerHeartbeat workerHeartbeat;

	public WorkerHeartbeatJob(RunStateService runStateService, WorkerHeartbeat workerHeartbeat) {
		this.runStateService = runStateService;
		this.workerHeartbeat = workerHeartbeat;
	}

	@Scheduled(fixedDelayString = "${scheduler.worker.heartbeat-interval-ms:5000}")
	public void publishHeartbeat() {
		try {
			workerHeartbeat.heartbeat(runStateService.workerId());
		} catch (RuntimeException exception) {
			log.warn("Redis is unavailable; worker heartbeat was not published");
		}
	}
}