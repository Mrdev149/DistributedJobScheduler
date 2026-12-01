package com.example.scheduler.service;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import static org.mockito.Mockito.verify;

@ExtendWith(MockitoExtension.class)
class JobProcessingServiceTest {
	@Mock
	private ClaimService claimService;

	@InjectMocks
	private JobProcessingService jobProcessingService;

	@Test
	void delegatesDueWorkToClaimService() {
		jobProcessingService.processDueJobs();

		verify(claimService).claimDueJobs();
	}
}