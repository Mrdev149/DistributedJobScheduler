package com.example.scheduler;

import com.example.scheduler.domain.Job;
import com.example.scheduler.domain.JobRun;
import com.example.scheduler.domain.OutboxEvent;
import com.example.scheduler.domain.ScheduleType;
import com.example.scheduler.dto.CreateJobRequest;
import com.example.scheduler.repository.JobRepository;
import com.example.scheduler.repository.JobRunRepository;
import com.example.scheduler.repository.OutboxEventRepository;
import com.example.scheduler.service.ClaimService;
import com.example.scheduler.service.RunStateService;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@Testcontainers
@SpringBootTest(properties = "scheduler.kafka.enabled=false")
@AutoConfigureMockMvc
@ActiveProfiles("test")
class JobApiIntegrationTest {
	private static final String API_KEY = "integration-test-api-key";
	private static final String OTHER_TENANT_API_KEY = "another-test-api-key";
	private static final String TENANT_ID = "integration-test";
	@Container
	static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

	@Container
	static final GenericContainer<?> REDIS = new GenericContainer<>(DockerImageName.parse("redis:7.4-alpine"))
			.withExposedPorts(6379);

	@DynamicPropertySource
	static void configureDatabase(DynamicPropertyRegistry registry) {
		registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
		registry.add("spring.datasource.username", POSTGRES::getUsername);
		registry.add("spring.datasource.password", POSTGRES::getPassword);
		registry.add("spring.data.redis.host", REDIS::getHost);
		registry.add("spring.data.redis.port", REDIS::getFirstMappedPort);
	}

	@Autowired
	private MockMvc mockMvc;

	@Autowired
	private ObjectMapper objectMapper;

	@Autowired
	private JobRepository jobRepository;

	@Autowired
	private JobRunRepository jobRunRepository;

	@Autowired
	private OutboxEventRepository outboxEventRepository;

	@Autowired
	private ClaimService claimService;

	@Autowired
	private RunStateService runStateService;

	@BeforeEach
	void clearDatabase() {
		outboxEventRepository.deleteAll();
		jobRunRepository.deleteAll();
		jobRepository.deleteAll();
	}

	@Test
	void claimingDueOnceJobCreatesPendingRunAndCompletesTheJob() throws Exception {
		Instant runAt = Instant.now().plusSeconds(30);
		CreateJobRequest request = new CreateJobRequest("acceptance-job", ScheduleType.ONCE,
				runAt, null, null, "https://example.test/hook", "{}", null, null);
		String responseBody = mockMvc.perform(post("/jobs")
					.header("X-API-Key", API_KEY)
					.contentType(MediaType.APPLICATION_JSON)
					.content(objectMapper.writeValueAsString(request)))
				.andExpect(status().isCreated())
				.andExpect(jsonPath("$.status").value("ACTIVE"))
				.andReturn().getResponse().getContentAsString();
		JsonNode response = objectMapper.readTree(responseBody);
		long jobId = response.get("id").asLong();

		Job job = jobRepository.findById(jobId).orElseThrow();
		job.setNextRunAt(Instant.now().minusSeconds(1));
		jobRepository.save(job);
		assertEquals(1, claimService.claimDueJobs());
		List<JobRun> runs = jobRunRepository.findAllForJob(jobId);
		assertEquals(1, runs.size());
		assertEquals("PENDING", runs.getFirst().getStatus().name());
		OutboxEvent event = outboxEventRepository.findAll().getFirst();
		assertEquals(jobId, event.getAggregateId());
		assertEquals("job.due", event.getTopic());
		assertEquals(3, event.getPayload().get("maxRetries").asInt());
		long runId = runs.getFirst().getId();
		assertEquals(1, runStateService.markRunning(runId).orElseThrow());
		assertTrue(runStateService.markFailed(runId, "retryable failure"));
		assertEquals(2, runStateService.markRunning(runId).orElseThrow());
		assertTrue(runStateService.markDead(runId, null));
		JobRun deadRun = jobRunRepository.findAllForJob(jobId).getFirst();
		assertEquals("DEAD", deadRun.getStatus().name());
		assertEquals(2, deadRun.getAttempt());
		assertEquals("retryable failure", deadRun.getErrorMessage());
		assertEquals("COMPLETED", jobRepository.findById(jobId).orElseThrow().getStatus().name());
	}

	@Test
	void testWebhookEndpointSupportsAConfigurableFailureRate() throws Exception {
		for (String body : new String[] {"{}", "{\"n\":1}", null}) {
			assertWebhookResponse(0, body, 200, 0);
			assertWebhookResponse(100, body, 500, 0);
		}
		assertWebhookResponse(0, "{}", 200, 1);
		mockMvc.perform(post("/test/mock-webhook").param("delaySeconds", "-1"))
				.andExpect(status().isBadRequest());
	}

	@Test
	void unknownPathsReturnNotFound() throws Exception {
		mockMvc.perform(get("/missing-path").header("X-API-Key", API_KEY))
				.andExpect(status().isNotFound())
				.andExpect(jsonPath("$.status").value(404));
	}

	@Test
	void validatesRequestsAndReturnsNotFoundErrors() throws Exception {
		CreateJobRequest invalidRequest = new CreateJobRequest("", ScheduleType.ONCE,
				Instant.now().minusSeconds(1), null, null, "", null, null, null);
		mockMvc.perform(post("/jobs")
					.header("X-API-Key", API_KEY)
					.contentType(MediaType.APPLICATION_JSON)
					.content(objectMapper.writeValueAsString(invalidRequest)))
				.andExpect(status().isBadRequest())
				.andExpect(jsonPath("$.status").value(400))
				.andExpect(jsonPath("$.message").isNotEmpty())
				.andExpect(jsonPath("$.timestamp").isNotEmpty());

		mockMvc.perform(get("/jobs/999999").header("X-API-Key", API_KEY))
				.andExpect(status().isNotFound())
				.andExpect(jsonPath("$.status").value(404));
	}

	@Test
	void exposesTenantJobLifecycleAndRunHistoryEndpoints() throws Exception {
		CreateJobRequest request = new CreateJobRequest("lifecycle-job", ScheduleType.ONCE,
				Instant.now().plusSeconds(3600), null, null, "https://example.test/hook", "{}", null, null);
		String responseBody = mockMvc.perform(post("/jobs")
					.header("X-API-Key", API_KEY)
					.contentType(MediaType.APPLICATION_JSON)
					.content(objectMapper.writeValueAsString(request)))
				.andExpect(status().isCreated())
				.andReturn().getResponse().getContentAsString();
		long jobId = objectMapper.readTree(responseBody).get("id").asLong();

		mockMvc.perform(get("/jobs/{id}", jobId).header("X-API-Key", API_KEY)).andExpect(status().isOk())
				.andExpect(jsonPath("$.id").value(jobId));
		mockMvc.perform(get("/jobs").header("X-API-Key", API_KEY))
				.andExpect(status().isOk()).andExpect(jsonPath("$[0].id").value(jobId));
		mockMvc.perform(post("/jobs/{id}/pause", jobId).header("X-API-Key", API_KEY))
				.andExpect(status().isOk()).andExpect(jsonPath("$.status").value("PAUSED"));
		mockMvc.perform(post("/jobs/{id}/resume", jobId).header("X-API-Key", API_KEY))
				.andExpect(status().isOk()).andExpect(jsonPath("$.status").value("ACTIVE"));
		mockMvc.perform(get("/jobs/{id}/runs", jobId).header("X-API-Key", API_KEY))
				.andExpect(status().isOk()).andExpect(jsonPath("$").isArray());
		mockMvc.perform(delete("/jobs/{id}", jobId).header("X-API-Key", API_KEY)).andExpect(status().isNoContent());
		mockMvc.perform(post("/jobs/{id}/pause", jobId).header("X-API-Key", API_KEY))
				.andExpect(status().isConflict()).andExpect(jsonPath("$.status").value(409));
		mockMvc.perform(get("/jobs/{id}", jobId).header("X-API-Key", API_KEY))
				.andExpect(status().isOk()).andExpect(jsonPath("$.status").value("CANCELLED"));
		assertNotNull(jobRepository.findById(jobId).orElseThrow().getCreatedAt());
		assertTrue(jobRunRepository.findAllForJob(jobId).isEmpty());
	}

	@Test
	void rejectsMissingOrInvalidApiKeys() throws Exception {
		mockMvc.perform(get("/jobs"))
				.andExpect(status().isUnauthorized())
				.andExpect(jsonPath("$.status").value(401));
		mockMvc.perform(get("/jobs").header("X-API-Key", "invalid-key"))
				.andExpect(status().isUnauthorized())
				.andExpect(jsonPath("$.status").value(401));
	}

	@Test
	void tenantCannotReadOrChangeAnotherTenantsJobs() throws Exception {
		String requestBody = """
				{"tenantId":"forged-tenant","name":"private-job","scheduleType":"ONCE",
				"runAt":"%s","targetUrl":"https://example.test/hook","payload":"{}"}
				""".formatted(Instant.now().plusSeconds(3600));
		String responseBody = mockMvc.perform(post("/jobs")
					.header("X-API-Key", API_KEY)
					.contentType(MediaType.APPLICATION_JSON)
					.content(requestBody))
				.andExpect(status().isCreated())
				.andExpect(jsonPath("$.tenantId").value(TENANT_ID))
				.andReturn().getResponse().getContentAsString();
		long jobId = objectMapper.readTree(responseBody).get("id").asLong();

		mockMvc.perform(get("/jobs/{id}", jobId).header("X-API-Key", OTHER_TENANT_API_KEY))
				.andExpect(status().isNotFound());
		mockMvc.perform(post("/jobs/{id}/pause", jobId).header("X-API-Key", OTHER_TENANT_API_KEY))
				.andExpect(status().isNotFound());
		mockMvc.perform(post("/jobs/{id}/resume", jobId).header("X-API-Key", OTHER_TENANT_API_KEY))
				.andExpect(status().isNotFound());
		mockMvc.perform(delete("/jobs/{id}", jobId).header("X-API-Key", OTHER_TENANT_API_KEY))
				.andExpect(status().isNotFound());
		mockMvc.perform(get("/jobs/{id}/runs", jobId).header("X-API-Key", OTHER_TENANT_API_KEY))
				.andExpect(status().isNotFound());
		mockMvc.perform(get("/jobs").param("tenantId", TENANT_ID).header("X-API-Key", OTHER_TENANT_API_KEY))
				.andExpect(status().isOk()).andExpect(jsonPath("$").isEmpty());
		mockMvc.perform(get("/jobs").param("tenantId", "forged-tenant").header("X-API-Key", API_KEY))
				.andExpect(status().isOk()).andExpect(jsonPath("$[0].tenantId").value(TENANT_ID));
	}

	private void assertWebhookResponse(int failureRate, String body, int expectedStatus, int delaySeconds)
			throws Exception {
		var request = post("/test/mock-webhook")
				.param("failureRate", Integer.toString(failureRate))
				.param("delaySeconds", Integer.toString(delaySeconds));
		if (body != null) {
			request.contentType(MediaType.APPLICATION_JSON).content(body);
		}
		mockMvc.perform(request).andExpect(status().is(expectedStatus));
	}
}