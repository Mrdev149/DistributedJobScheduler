package com.example.scheduler.service;

import com.example.scheduler.domain.JobDueMessage;

public interface JobExecutor {
	void execute(JobDueMessage message);
}