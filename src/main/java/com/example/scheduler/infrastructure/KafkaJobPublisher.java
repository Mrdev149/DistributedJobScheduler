package com.example.scheduler.infrastructure;

import com.example.scheduler.domain.JobDueMessage;
import com.example.scheduler.service.JobPublisher;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.concurrent.ExecutionException;

@Component
@ConditionalOnProperty(name = "scheduler.kafka.enabled", havingValue = "true", matchIfMissing = true)
public class KafkaJobPublisher implements JobPublisher {
	private final KafkaTemplate<String, JobDueMessage> kafkaTemplate;

	public KafkaJobPublisher(KafkaTemplate<String, JobDueMessage> kafkaTemplate) {
		this.kafkaTemplate = kafkaTemplate;
	}

	@Override
	public void publish(String topic, String messageKey, JobDueMessage message) {
		try {
			kafkaTemplate.send(topic, messageKey, message).get();
		} catch (InterruptedException exception) {
			Thread.currentThread().interrupt();
			throw new IllegalStateException("Interrupted while publishing a due job", exception);
		} catch (ExecutionException exception) {
			throw new IllegalStateException("Failed to publish a due job", exception.getCause());
		}
	}
}