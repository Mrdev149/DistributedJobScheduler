package com.example.scheduler.service;

import com.example.scheduler.domain.ScheduledExecution;

public interface JobExecutor {
	void execute(ScheduledExecution execution);
}