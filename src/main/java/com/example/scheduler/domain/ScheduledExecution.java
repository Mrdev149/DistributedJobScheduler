package com.example.scheduler.domain;

public record ScheduledExecution(
		Long runId,
		Long jobId,
		String targetUrl,
		String payload,
		int timeoutSeconds
) {
}