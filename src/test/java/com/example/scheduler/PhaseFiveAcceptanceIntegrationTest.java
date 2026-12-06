package com.example.scheduler;

import com.example.scheduler.domain.ScheduleType;
import com.example.scheduler.dto.CreateJobRequest;
import com.example.scheduler.repository.JobRepository;
import com.example.scheduler.repository.JobRunRepository;
import com.example.scheduler.service.ClaimService;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.MeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@Testcontainers
@SpringBootTest(properties = {
		"scheduler.loop.enabled=false",
		"scheduler.outbox.relay.enabled=false",
		"scheduler.recovery.fixed-delay-ms=3600000",
		"scheduler.worker.heartbeat-interval-ms=3600000"
})
@AutoConfigureMockMvc
@ActiveProfiles("test")
class PhaseFiveAcceptanceIntegrationTest {
	private static final String API_KEY = "integration-test-api-key";
	private static final String OTHER_TENANT_API_KEY = "another-test-api-key";
	private static final String TENANT_ID = "integration-test";

	@Container
	static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

	@Container
	static final KafkaContainer KAFKA = new KafkaContainer(DockerImageName.parse("apache/kafka:3.8.0"));

	@Container
	static final GenericContainer<?> REDIS = new GenericContainer<>(DockerImageName.parse("redis:7.4-alpine"))
			.withExposedPorts(6379);

	@DynamicPropertySource
	static void configureContainers(DynamicPropertyRegistry registry) {
		registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
		registry.add("spring.datasource.username", POSTGRES::getUsername);
		registry.add("spring.datasource.password", POSTGRES::getPassword);
		registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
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
	private JdbcTemplate jdbcTemplate;

	@Autowired
	private StringRedisTemplate redisTemplate;

	@Autowired
	private ClaimService claimService;

	@Autowired
	private MeterRegistry meterRegistry;

	@BeforeEach
	void clearState() {
		jdbcTemplate.update("DELETE FROM outbox_event");
		jobRunRepository.deleteAll();
		jobRepository.deleteAll();
		redisTemplate.delete("rate:{" + TENANT_ID + "}");
	}

	@Test
	void authenticatesTenantAndPublishesSchedulerMetrics() throws Exception {
		CreateJobRequest request = new CreateJobRequest("phase-five-metrics", ScheduleType.ONCE,
				Instant.now().plusSeconds(3600), null, null, "https://example.test/hook", "{}", null, null);
		String responseBody = mockMvc.perform(post("/jobs")
					.header("X-API-Key", API_KEY)
					.contentType(MediaType.APPLICATION_JSON)
					.content(objectMapper.writeValueAsString(request)))
				.andExpect(status().isCreated())
				.andExpect(jsonPath("$.tenantId").value(TENANT_ID))
				.andReturn().getResponse().getContentAsString();
		long jobId = objectMapper.readTree(responseBody).get("id").asLong();

		jdbcTemplate.update("UPDATE job SET next_run_at = now() - interval '1 second' WHERE id = ?", jobId);
		assertEquals(1, claimService.claimDueJobs());

		assertTrue(meterRegistry.get("scheduler.runs").tag("status", "pending").counter().count() >= 1);
		assertTrue(meterRegistry.get("scheduler.claim.latency").timer().count() >= 1);
		assertEquals(1.0, meterRegistry.get("scheduler.outbox.backlog").gauge().value());

		mockMvc.perform(get("/actuator/metrics/scheduler.outbox.backlog"))
				.andExpect(status().isUnauthorized());
		mockMvc.perform(get("/actuator/metrics/scheduler.outbox.backlog").header("X-API-Key", API_KEY))
				.andExpect(status().isOk())
				.andExpect(jsonPath("$.name").value("scheduler.outbox.backlog"));
	}

	@Test
	void tenantCannotReadAnotherTenantsJobsOrOverrideItsOwnListing() throws Exception {
		CreateJobRequest request = new CreateJobRequest("phase-five-isolation", ScheduleType.ONCE,
				Instant.now().plusSeconds(3600), null, null, "https://example.test/hook", "{}", null, null);
		String responseBody = mockMvc.perform(post("/jobs")
					.header("X-API-Key", API_KEY)
					.contentType(MediaType.APPLICATION_JSON)
					.content(objectMapper.writeValueAsString(request)))
				.andExpect(status().isCreated())
				.andReturn().getResponse().getContentAsString();
		JsonNode response = objectMapper.readTree(responseBody);
		long jobId = response.get("id").asLong();

		mockMvc.perform(get("/jobs/{id}", jobId).header("X-API-Key", OTHER_TENANT_API_KEY))
				.andExpect(status().isNotFound());
		mockMvc.perform(get("/jobs").param("tenantId", TENANT_ID).header("X-API-Key", OTHER_TENANT_API_KEY))
				.andExpect(status().isOk()).andExpect(jsonPath("$").isEmpty());
		mockMvc.perform(get("/jobs").param("tenantId", "another-test-tenant").header("X-API-Key", API_KEY))
				.andExpect(status().isOk()).andExpect(jsonPath("$[0].tenantId").value(TENANT_ID));
	}
}