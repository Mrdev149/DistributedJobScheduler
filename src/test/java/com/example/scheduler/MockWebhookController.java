package com.example.scheduler;

import com.example.scheduler.controller.TestProfileMockWebhookController;
import org.springframework.http.ResponseEntity;

public class MockWebhookController {
	private final TestProfileMockWebhookController delegate = new TestProfileMockWebhookController();

	public ResponseEntity<Void> invoke(int failureRate) {
		return delegate.invoke(failureRate, 0);
	}

	public ResponseEntity<Void> invoke(int failureRate, int delaySeconds) {
		return delegate.invoke(failureRate, delaySeconds);
	}
}