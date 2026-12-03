package com.example.scheduler.service;

public interface RateLimiter {
	RateLimitDecision acquire(String tenantId);
}