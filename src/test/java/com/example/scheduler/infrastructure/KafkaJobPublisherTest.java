package com.example.scheduler.infrastructure;

import com.example.scheduler.domain.JobDueMessage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.concurrent.CompletableFuture;

import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class KafkaJobPublisherTest {
	@Mock
	private KafkaTemplate<String, JobDueMessage> kafkaTemplate;

	@Test
	void publishesMessageWithJobIdAsKafkaKeyAndWaitsForAcknowledgement() {
		JobDueMessage message = new JobDueMessage(10L, 20L, "https://example.test/hook", "{}", 30, 3);
		when(kafkaTemplate.send("job.due", "20", message))
				.thenReturn(CompletableFuture.completedFuture(null));
		KafkaJobPublisher publisher = new KafkaJobPublisher(kafkaTemplate);

		publisher.publish("job.due", "20", message);

		verify(kafkaTemplate).send("job.due", "20", message);
	}
}