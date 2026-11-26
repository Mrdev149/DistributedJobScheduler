package com.example.scheduler.dto;

import com.example.scheduler.domain.JobStatus;
import com.example.scheduler.domain.ScheduleType;

import java.time.Instant;

public record JobResponse(
		Long id,
		String tenantId,
		String name,
		ScheduleType scheduleType,
		Instant runAt,
		Long intervalSeconds,
		String cronExpression,
		String targetUrl,
		String payload,
		JobStatus status,
		Instant nextRunAt,
		int maxRetries,
		int timeoutSeconds,
		Instant createdAt
) {
}