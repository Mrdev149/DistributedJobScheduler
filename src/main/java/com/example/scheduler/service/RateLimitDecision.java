package com.example.scheduler.service;

public record RateLimitDecision(boolean allowed, long retryAfterSeconds) {
}