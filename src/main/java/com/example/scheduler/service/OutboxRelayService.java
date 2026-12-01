package com.example.scheduler.service;

import com.example.scheduler.domain.JobDueMessage;
import com.example.scheduler.domain.OutboxEvent;
import com.example.scheduler.repository.OutboxEventRepository;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

@Service
@ConditionalOnProperty(name = "scheduler.kafka.enabled", havingValue = "true", matchIfMissing = true)
public class OutboxRelayService {
	private static final int RELAY_BATCH_SIZE = 100;

	private final OutboxEventRepository outboxEventRepository;
	private final JobPublisher jobPublisher;
	private final ObjectMapper objectMapper;

	public OutboxRelayService(OutboxEventRepository outboxEventRepository, JobPublisher jobPublisher,
			ObjectMapper objectMapper) {
		this.outboxEventRepository = outboxEventRepository;
		this.jobPublisher = jobPublisher;
		this.objectMapper = objectMapper;
	}

	@Transactional
	public int publishPendingEvents() {
		List<OutboxEvent> events = outboxEventRepository.claimNewEvents(RELAY_BATCH_SIZE);
		for (OutboxEvent event : events) {
			JobDueMessage message = deserialize(event);
			jobPublisher.publish(event.getTopic(), event.getMessageKey(), message);
			if (outboxEventRepository.markSent(event.getId()) != 1) {
				throw new IllegalStateException("Outbox event could not be marked SENT: " + event.getId());
			}
		}
		return events.size();
	}

	private JobDueMessage deserialize(OutboxEvent event) {
		try {
			return objectMapper.treeToValue(event.getPayload(), JobDueMessage.class);
		} catch (JsonProcessingException exception) {
			throw new IllegalStateException("Outbox event has an invalid job message: " + event.getId(), exception);
		}
	}
}