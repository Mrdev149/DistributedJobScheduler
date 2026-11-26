package com.example.scheduler.infrastructure;

import com.example.scheduler.domain.ScheduledExecution;
import com.example.scheduler.service.JobExecutor;
import com.example.scheduler.service.WebhookExecutionException;
import org.springframework.http.MediaType;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientResponseException;

import java.net.URI;
import java.time.Duration;

@Component
public class HttpJobExecutor implements JobExecutor {
	@Override
	public void execute(ScheduledExecution execution) {
		SimpleClientHttpRequestFactory requestFactory = new SimpleClientHttpRequestFactory();
		Duration timeout = Duration.ofSeconds(execution.timeoutSeconds());
		requestFactory.setConnectTimeout(timeout);
		requestFactory.setReadTimeout(timeout);

		try {
			RestClient.builder()
					.requestFactory(requestFactory)
					.build()
					.post()
					.uri(URI.create(execution.targetUrl()))
					.contentType(MediaType.APPLICATION_JSON)
					.body(execution.payload() == null ? "" : execution.payload())
					.retrieve()
					.toBodilessEntity();
		} catch (RestClientResponseException exception) {
			throw new WebhookExecutionException("Webhook returned HTTP " + exception.getStatusCode().value());
		} catch (RuntimeException exception) {
			throw new WebhookExecutionException("Webhook request failed");
		}
	}
}