package com.example.scheduler;

import com.example.scheduler.domain.Job;
import com.example.scheduler.domain.JobRun;
import com.example.scheduler.dto.CreateJobRequest;
import com.example.scheduler.domain.ScheduleType;
import com.example.scheduler.repository.JobRepository;
import com.example.scheduler.repository.JobRunRepository;
import com.example.scheduler.service.JobExecutor;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.containers.PostgreSQLContainer;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.timeout;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@Testcontainers(disabledWithoutDocker = true)
@SpringBootTest
@AutoConfigureMockMvc
class JobApiIntegrationTest {
	@Container
	static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

	@DynamicPropertySource
	static void configureDatabase(DynamicPropertyRegistry registry) {
		registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
		registry.add("spring.datasource.username", POSTGRES::getUsername);
		registry.add("spring.datasource.password", POSTGRES::getPassword);
	}

	@Autowired
	private MockMvc mockMvc;

	@Autowired
	private ObjectMapper objectMapper;

	@Autowired
	private JobRepository jobRepository;

	@Autowired
	private JobRunRepository jobRunRepository;

	@MockitoBean
	private JobExecutor jobExecutor;

	@BeforeEach
	void clearDatabase() {
		jobRunRepository.deleteAll();
		jobRepository.deleteAll();
		reset(jobExecutor);
	}

	@Test
	@Timeout(60)
	void onceJobScheduledThirtySecondsAheadRunsOnceAndCompletes() throws Exception {
		Instant runAt = Instant.now().plusSeconds(30);
		CreateJobRequest request = new CreateJobRequest("tenant-a", "acceptance-job", ScheduleType.ONCE,
				runAt, null, null, "https://example.test/hook", "{}", null, null);
		String responseBody = mockMvc.perform(post("/jobs")
					.contentType(MediaType.APPLICATION_JSON)
					.content(objectMapper.writeValueAsString(request)))
				.andExpect(status().isCreated())
				.andExpect(jsonPath("$.status").value("ACTIVE"))
				.andReturn().getResponse().getContentAsString();
		JsonNode response = objectMapper.readTree(responseBody);
		long jobId = response.get("id").asLong();

		long deadline = System.nanoTime() + Duration.ofSeconds(45).toNanos();
		List<JobRun> runs = List.of();
		while (System.nanoTime() < deadline) {
			runs = jobRunRepository.findAllForJob(jobId);
			if (runs.size() == 1 && "SUCCESS".equals(runs.getFirst().getStatus().name())) {
				break;
			}
			Thread.sleep(250);
		}

		assertEquals(1, runs.size());
		assertEquals("SUCCESS", runs.getFirst().getStatus().name());
		Job job = jobRepository.findById(jobId).orElseThrow();
		assertEquals("COMPLETED", job.getStatus().name());
		verify(jobExecutor, timeout(1000)).execute(org.mockito.ArgumentMatchers.any());
	}

	@Test
	void validatesRequestsAndReturnsNotFoundErrors() throws Exception {
		CreateJobRequest invalidRequest = new CreateJobRequest("", "", ScheduleType.ONCE,
				Instant.now().minusSeconds(1), null, null, "", null, null, null);
		mockMvc.perform(post("/jobs")
					.contentType(MediaType.APPLICATION_JSON)
					.content(objectMapper.writeValueAsString(invalidRequest)))
				.andExpect(status().isBadRequest())
				.andExpect(jsonPath("$.status").value(400))
				.andExpect(jsonPath("$.message").isNotEmpty())
				.andExpect(jsonPath("$.timestamp").isNotEmpty());

		mockMvc.perform(get("/jobs/999999"))
				.andExpect(status().isNotFound())
				.andExpect(jsonPath("$.status").value(404));
	}

	@Test
	void exposesTenantJobLifecycleAndRunHistoryEndpoints() throws Exception {
		CreateJobRequest request = new CreateJobRequest("tenant-lifecycle", "lifecycle-job", ScheduleType.ONCE,
				Instant.now().plusSeconds(3600), null, null, "https://example.test/hook", "{}", null, null);
		String responseBody = mockMvc.perform(post("/jobs")
					.contentType(MediaType.APPLICATION_JSON)
					.content(objectMapper.writeValueAsString(request)))
				.andExpect(status().isCreated())
				.andReturn().getResponse().getContentAsString();
		long jobId = objectMapper.readTree(responseBody).get("id").asLong();

		mockMvc.perform(get("/jobs/{id}", jobId)).andExpect(status().isOk())
				.andExpect(jsonPath("$.id").value(jobId));
		mockMvc.perform(get("/jobs").param("tenantId", "tenant-lifecycle"))
				.andExpect(status().isOk()).andExpect(jsonPath("$[0].id").value(jobId));
		mockMvc.perform(post("/jobs/{id}/pause", jobId))
				.andExpect(status().isOk()).andExpect(jsonPath("$.status").value("PAUSED"));
		mockMvc.perform(post("/jobs/{id}/resume", jobId))
				.andExpect(status().isOk()).andExpect(jsonPath("$.status").value("ACTIVE"));
		mockMvc.perform(get("/jobs/{id}/runs", jobId))
				.andExpect(status().isOk()).andExpect(jsonPath("$").isArray());
		mockMvc.perform(delete("/jobs/{id}", jobId)).andExpect(status().isNoContent());
		mockMvc.perform(post("/jobs/{id}/pause", jobId))
				.andExpect(status().isConflict()).andExpect(jsonPath("$.status").value(409));
		mockMvc.perform(get("/jobs/{id}", jobId))
				.andExpect(status().isOk()).andExpect(jsonPath("$.status").value("CANCELLED"));
		assertNotNull(jobRepository.findById(jobId).orElseThrow().getCreatedAt());
		assertTrue(jobRunRepository.findAllForJob(jobId).isEmpty());
	}
}