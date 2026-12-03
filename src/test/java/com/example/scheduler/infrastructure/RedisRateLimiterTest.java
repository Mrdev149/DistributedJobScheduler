package com.example.scheduler.infrastructure;

import com.example.scheduler.service.RateLimitDecision;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentMatchers;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doThrow;

@ExtendWith(MockitoExtension.class)
class RedisRateLimiterTest {
	@Mock
	private StringRedisTemplate redisTemplate;

	@Test
	void allowsRequestWhenRedisTimesOut() {
		doThrow(new QueryTimeoutException("Redis unavailable")).when(redisTemplate).execute(
				ArgumentMatchers.<RedisScript<Long>>any(),
				ArgumentMatchers.<List<String>>any(),
				ArgumentMatchers.anyString(), ArgumentMatchers.anyString());
		RedisRateLimiter rateLimiter = new RedisRateLimiter(redisTemplate, 100, 60);

		RateLimitDecision decision = rateLimiter.acquire("tenant");

		assertTrue(decision.allowed());
	}
}