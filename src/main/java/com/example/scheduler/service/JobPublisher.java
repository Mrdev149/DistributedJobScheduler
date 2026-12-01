package com.example.scheduler.service;

import com.example.scheduler.domain.JobDueMessage;

public interface JobPublisher {
	void publish(String topic, String messageKey, JobDueMessage message);
}