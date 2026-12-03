package com.example.scheduler.infrastructure;

import com.example.scheduler.service.OutboxRelayService;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = {"scheduler.kafka.enabled", "scheduler.outbox.relay.enabled"},
		havingValue = "true", matchIfMissing = true)
public class OutboxRelay {
	private final OutboxRelayService outboxRelayService;

	public OutboxRelay(OutboxRelayService outboxRelayService) {
		this.outboxRelayService = outboxRelayService;
	}

	@Scheduled(fixedDelay = 1000)
	public void relayNewEvents() {
		outboxRelayService.publishPendingEvents();
	}
}