package com.example.scheduler.controller;

import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.concurrent.ThreadLocalRandom;

@RestController
@Profile("test")
public class TestProfileMockWebhookController {
	@PostMapping("/test/mock-webhook")
	public ResponseEntity<Void> invoke(@RequestParam(defaultValue = "0") int failureRate,
			@RequestParam(defaultValue = "0") int delaySeconds) {
		if (failureRate < 0 || failureRate > 100 || delaySeconds < 0) {
			return ResponseEntity.badRequest().build();
		}
		try {
			Thread.sleep(delaySeconds * 1000L);
		} catch (InterruptedException exception) {
			Thread.currentThread().interrupt();
			return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).build();
		}
		if (ThreadLocalRandom.current().nextInt(100) < failureRate) {
			return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).build();
		}
		return ResponseEntity.ok().build();
	}
}