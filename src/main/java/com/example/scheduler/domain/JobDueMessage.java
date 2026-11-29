package com.example.scheduler.domain;

public record JobDueMessage(
		Long runId,
		Long jobId,
		String targetUrl,
		String payload,
		int timeoutSeconds,
		int maxRetries
) {
}