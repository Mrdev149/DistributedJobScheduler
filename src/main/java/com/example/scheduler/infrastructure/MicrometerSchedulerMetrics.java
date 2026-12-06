package com.example.scheduler.infrastructure;

import com.example.scheduler.domain.JobRunStatus;
import com.example.scheduler.domain.OutboxEventStatus;
import com.example.scheduler.repository.OutboxEventRepository;
import com.example.scheduler.service.SchedulerMetrics;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Locale;

@Component
public class MicrometerSchedulerMetrics implements SchedulerMetrics {
	private final MeterRegistry meterRegistry;

	public MicrometerSchedulerMetrics(MeterRegistry meterRegistry, OutboxEventRepository outboxEventRepository) {
		this.meterRegistry = meterRegistry;
		Gauge.builder("scheduler.outbox.backlog", outboxEventRepository,
					repository -> repository.countByStatus(OutboxEventStatus.NEW))
				.description("Number of outbox events waiting to be published")
				.register(meterRegistry);
	}

	@Override
	public void recordRunStatus(JobRunStatus status) {
		meterRegistry.counter("scheduler.runs", "status", status.name().toLowerCase(Locale.ROOT)).increment();
	}

	@Override
	public void recordClaimLatency(Duration duration) {
		meterRegistry.timer("scheduler.claim.latency").record(duration);
	}
}