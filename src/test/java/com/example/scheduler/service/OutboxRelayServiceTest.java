package com.example.scheduler.service;

import com.example.scheduler.domain.JobDueMessage;
import com.example.scheduler.domain.OutboxEvent;
import com.example.scheduler.repository.OutboxEventRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class OutboxRelayServiceTest {
	@Mock
	private OutboxEventRepository outboxEventRepository;

	@Mock
	private JobPublisher jobPublisher;

	@Test
	void acknowledgesBeforeMarkingTheOutboxEventSent() {
		JobDueMessage message = new JobDueMessage(10L, 20L, "https://example.test/hook", "{}", 30, 3);
		OutboxEvent event = event(message);
		when(outboxEventRepository.claimNewEvents(100)).thenReturn(List.of(event));
		when(outboxEventRepository.markSent(5L)).thenReturn(1);
		OutboxRelayService service = new OutboxRelayService(outboxEventRepository, jobPublisher, new ObjectMapper());

		assertEquals(1, service.publishPendingEvents());

		InOrder inOrder = inOrder(jobPublisher, outboxEventRepository);
		inOrder.verify(jobPublisher).publish("job.due", "20", message);
		inOrder.verify(outboxEventRepository).markSent(5L);
	}

	@Test
	void leavesTheEventNewWhenPublishingFails() {
		JobDueMessage message = new JobDueMessage(10L, 20L, "https://example.test/hook", "{}", 30, 3);
		OutboxEvent event = event(message);
		when(outboxEventRepository.claimNewEvents(100)).thenReturn(List.of(event));
		doThrow(new IllegalStateException("Kafka unavailable"))
				.when(jobPublisher).publish("job.due", "20", message);
		OutboxRelayService service = new OutboxRelayService(outboxEventRepository, jobPublisher, new ObjectMapper());

		assertThrows(IllegalStateException.class, service::publishPendingEvents);

		verify(outboxEventRepository, never()).markSent(5L);
	}

	private static OutboxEvent event(JobDueMessage message) {
		OutboxEvent event = new OutboxEvent();
		event.setId(5L);
		event.setAggregateId(message.jobId());
		event.setTopic("job.due");
		event.setMessageKey(message.jobId().toString());
		event.setPayload(new ObjectMapper().valueToTree(message));
		return event;
	}
}