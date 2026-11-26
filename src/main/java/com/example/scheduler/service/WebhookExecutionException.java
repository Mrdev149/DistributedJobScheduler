package com.example.scheduler.service;

public class WebhookExecutionException extends RuntimeException {
	public WebhookExecutionException(String message) {
		super(message);
	}
}