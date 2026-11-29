package com.example.scheduler.service;

import com.example.scheduler.domain.JobDueMessage;

public interface JobPublisher {
	void publish(JobDueMessage message);
}