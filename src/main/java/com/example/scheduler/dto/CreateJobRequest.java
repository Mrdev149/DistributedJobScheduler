package com.example.scheduler.dto;

import com.example.scheduler.domain.ScheduleType;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

import java.time.Instant;

public record CreateJobRequest(
		@NotBlank @Size(max = 64) String tenantId,
		@NotBlank @Size(max = 200) String name,
		@NotNull ScheduleType scheduleType,
		Instant runAt,
		@Min(5) Long intervalSeconds,
		@Size(max = 100) String cronExpression,
		@NotBlank @Size(max = 2000) String targetUrl,
		String payload,
		@Min(0) Integer maxRetries,
		@Min(1) Integer timeoutSeconds
) {
}