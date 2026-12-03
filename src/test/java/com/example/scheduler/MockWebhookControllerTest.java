package com.example.scheduler;

import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;

import static org.junit.jupiter.api.Assertions.assertEquals;

class MockWebhookControllerTest {
	private final MockWebhookController mockWebhookController = new MockWebhookController();

	@Test
	void configurableFailureRateControlsWebhookResponse() {
		assertEquals(HttpStatus.INTERNAL_SERVER_ERROR,
				mockWebhookController.invoke(100).getStatusCode());
		assertEquals(HttpStatus.OK, mockWebhookController.invoke(0).getStatusCode());
		assertEquals(HttpStatus.BAD_REQUEST, mockWebhookController.invoke(101).getStatusCode());
		assertEquals(HttpStatus.BAD_REQUEST, mockWebhookController.invoke(0, -1).getStatusCode());
	}
}