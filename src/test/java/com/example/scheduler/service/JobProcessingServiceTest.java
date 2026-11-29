package com.example.scheduler.service;

import com.example.scheduler.domain.JobDueMessage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.List;

import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class JobProcessingServiceTest {
	@Mock
	private ClaimService claimService;

	@Mock
	private JobPublisher jobPublisher;

	@InjectMocks
	private JobProcessingService jobProcessingService;

	@Test
	void publishesEveryClaimedRun() {
		JobDueMessage message = new JobDueMessage(10L, 20L, "https://example.test/hook", "{}", 30, 3);
		JobDueMessage anotherMessage = new JobDueMessage(11L, 21L, "https://example.test/other", null, 10, 0);
		when(claimService.claimDueJobs()).thenReturn(List.of(message, anotherMessage));

		jobProcessingService.processDueJobs();

		verify(jobPublisher).publish(message);
		verify(jobPublisher).publish(anotherMessage);
	}
}