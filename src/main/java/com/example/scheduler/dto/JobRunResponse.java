package com.example.scheduler.dto;

import com.example.scheduler.domain.JobRunStatus;

import java.time.Instant;

public record JobRunResponse(
		Long id,
		Long jobId,
		Instant scheduledFor,
		Instant startedAt,
		Instant finishedAt,
		JobRunStatus status,
		int attempt,
		String errorMessage
) {
}