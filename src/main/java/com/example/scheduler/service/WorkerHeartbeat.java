package com.example.scheduler.service;

public interface WorkerHeartbeat {
	void heartbeat(String workerId);

	boolean isAlive(String workerId);
}