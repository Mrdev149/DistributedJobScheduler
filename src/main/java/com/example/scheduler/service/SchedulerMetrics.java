package com.example.scheduler.service;

import com.example.scheduler.domain.JobRunStatus;

import java.time.Duration;

public interface SchedulerMetrics {
	void recordRunStatus(JobRunStatus status);

	void recordClaimLatency(Duration duration);
}