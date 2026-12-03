package com.example.scheduler.infrastructure;

import com.example.scheduler.service.WorkerHeartbeat;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;

@Component
public class RedisWorkerHeartbeat implements WorkerHeartbeat {
	private static final Logger log = LoggerFactory.getLogger(RedisWorkerHeartbeat.class);
	private static final String KEY_PREFIX = "heartbeat:{";

	private final StringRedisTemplate redisTemplate;
	private final Duration ttl;

	public RedisWorkerHeartbeat(StringRedisTemplate redisTemplate,
			@Value("${scheduler.worker.heartbeat-ttl-seconds:15}") long ttlSeconds) {
		if (ttlSeconds < 1) {
			throw new IllegalArgumentException("Worker heartbeat TTL must be positive");
		}
		this.redisTemplate = redisTemplate;
		this.ttl = Duration.ofSeconds(ttlSeconds);
	}

	@Override
	public void heartbeat(String workerId) {
		try {
			redisTemplate.opsForValue().set(heartbeatKey(workerId), "alive", ttl);
		} catch (RuntimeException exception) {
			log.warn("Redis is unavailable; worker heartbeat was not published");
		}
	}

	@Override
	public boolean isAlive(String workerId) {
		try {
			return Boolean.TRUE.equals(redisTemplate.hasKey(heartbeatKey(workerId)));
		} catch (RuntimeException exception) {
			log.warn("Redis is unavailable; worker heartbeat status is unknown");
			return true;
		}
	}

	private static String heartbeatKey(String workerId) {
		return KEY_PREFIX + workerId + "}";
	}
}