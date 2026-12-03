package com.example.scheduler.infrastructure;

import com.example.scheduler.service.RateLimitDecision;
import com.example.scheduler.service.RateLimiter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import java.util.List;

@Component
public class RedisRateLimiter implements RateLimiter {
	private static final Logger log = LoggerFactory.getLogger(RedisRateLimiter.class);
	private static final DefaultRedisScript<Long> RATE_LIMIT_SCRIPT = new DefaultRedisScript<>("""
			local count = redis.call('INCR', KEYS[1])
			if count == 1 then
				redis.call('EXPIRE', KEYS[1], ARGV[1])
			end
			if count <= tonumber(ARGV[2]) then
				return 0
			end
		local ttl = redis.call('TTL', KEYS[1])
		if ttl < 1 then
			return 1
		end
		return ttl
		""", Long.class);

	private final StringRedisTemplate redisTemplate;
	private final int creationLimit;
	private final int windowSeconds;

	public RedisRateLimiter(StringRedisTemplate redisTemplate,
			@Value("${scheduler.rate-limit.creations:100}") int creationLimit,
			@Value("${scheduler.rate-limit.window-seconds:60}") int windowSeconds) {
		if (creationLimit < 1 || windowSeconds < 1) {
			throw new IllegalArgumentException("Rate limit and window must be positive");
		}
		this.redisTemplate = redisTemplate;
		this.creationLimit = creationLimit;
		this.windowSeconds = windowSeconds;
	}

	@Override
	public RateLimitDecision acquire(String tenantId) {
		try {
			Long retryAfter = redisTemplate.execute(RATE_LIMIT_SCRIPT, List.of("rate:{" + tenantId + "}"),
					Integer.toString(windowSeconds), Integer.toString(creationLimit));
			if (retryAfter == null) {
				throw new IllegalStateException("Redis rate limiter returned no result");
			}
			return new RateLimitDecision(retryAfter == 0, retryAfter);
		} catch (RuntimeException exception) {
			log.warn("Redis is unavailable; rate limiting is failing open");
			return new RateLimitDecision(true, 0);
		}
	}
}