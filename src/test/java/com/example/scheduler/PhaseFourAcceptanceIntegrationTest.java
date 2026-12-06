package com.example.scheduler;

import com.example.scheduler.domain.Job;
import com.example.scheduler.domain.JobRun;
import com.example.scheduler.domain.JobRunStatus;
import com.example.scheduler.domain.JobStatus;
import com.example.scheduler.domain.ScheduleType;
import com.example.scheduler.dto.CreateJobRequest;
import com.example.scheduler.repository.JobRepository;
import com.example.scheduler.repository.JobRunRepository;
import com.example.scheduler.service.RecoveryService;
import com.example.scheduler.service.WorkerHeartbeat;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@Testcontainers
@SpringBootTest(properties = {
		"scheduler.kafka.enabled=false",
		"scheduler.loop.enabled=false",
		"scheduler.recovery.fixed-delay-ms=3600000",
		"scheduler.worker.heartbeat-interval-ms=3600000"
})
@AutoConfigureMockMvc
@ActiveProfiles("test")
class PhaseFourAcceptanceIntegrationTest {
	private static final String API_KEY = "integration-test-api-key";
	private static final String OTHER_TENANT_API_KEY = "another-test-api-key";
	private static final String TENANT_ID = "integration-test";
	@Container
	static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

	@Container
	static final GenericContainer<?> REDIS = new GenericContainer<>(DockerImageName.parse("redis:7.4-alpine"))
			.withExposedPorts(6379);

	@DynamicPropertySource
	static void configureContainers(DynamicPropertyRegistry registry) {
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
	private RecoveryService recoveryService;

	@Autowired
	private WorkerHeartbeat workerHeartbeat;

	@Autowired
	private StringRedisTemplate redisTemplate;

	@Autowired
	private JdbcTemplate jdbcTemplate;

	@BeforeEach
	void clearDatabase() {
		redisTemplate.delete("rate:{" + TENANT_ID + "}");
		redisTemplate.delete("rate:{another-test-tenant}");
		jdbcTemplate.update("DELETE FROM outbox_event");
		jobRunRepository.deleteAll();
		jobRepository.deleteAll();
	}

	@Test
	void rejectsTheOneHundredAndFirstJobCreationForATenantWithRetryAfter() throws Exception {
		Instant runAt = Instant.now().plusSeconds(3600);
		for (int index = 1; index <= 101; index++) {
			CreateJobRequest request = new CreateJobRequest("rate-limit-" + index, ScheduleType.ONCE,
					runAt, null, null, "https://example.test/hook", "{}", null, null);
			var response = mockMvc.perform(post("/jobs")
					.header("X-API-Key", API_KEY)
					.contentType(MediaType.APPLICATION_JSON)
					.content(objectMapper.writeValueAsString(request)));
			if (index <= 100) {
				response.andExpect(status().isCreated());
			} else {
				MvcResult result = response.andExpect(status().isTooManyRequests()).andReturn();
				assertTrue(Integer.parseInt(result.getResponse().getHeader("Retry-After")) > 0);
			}
		}
		assertEquals(100L, jdbcTemplate.queryForObject(
				"SELECT count(*) FROM job WHERE tenant_id = ?", Long.class, TENANT_ID));

		CreateJobRequest otherTenantRequest = new CreateJobRequest("other-tenant-rate-limit", ScheduleType.ONCE,
				runAt, null, null, "https://example.test/hook", "{}", null, null);
		mockMvc.perform(post("/jobs")
				.header("X-API-Key", OTHER_TENANT_API_KEY)
				.contentType(MediaType.APPLICATION_JSON)
				.content(objectMapper.writeValueAsString(otherTenantRequest)))
				.andExpect(status().isCreated());
		assertEquals(1L, jdbcTemplate.queryForObject(
				"SELECT count(*) FROM job WHERE tenant_id = ?", Long.class, "another-test-tenant"));
	}

	@Test
	void heartbeatKeepsLiveWorkersVisibleAndRecoveryRequeuesRunsFromDeadWorkers() {
		String liveWorkerId = "live-worker-" + UUID.randomUUID();
		workerHeartbeat.heartbeat(liveWorkerId);
		assertTrue(workerHeartbeat.isAlive(liveWorkerId));
		long heartbeatTtl = redisTemplate.getExpire("heartbeat:{" + liveWorkerId + "}", TimeUnit.SECONDS);
		assertTrue(heartbeatTtl > 0 && heartbeatTtl <= 15);

		Job liveWorkerJob = jobRepository.save(newJob("live-worker-run"));
		Job deadWorkerJob = jobRepository.save(newJob("dead-worker-run"));
		JobRun liveRun = jobRunRepository.save(runningRun(liveWorkerJob, liveWorkerId));
		JobRun deadRun = jobRunRepository.save(runningRun(deadWorkerJob, "dead-worker-" + UUID.randomUUID()));

		assertEquals(1, recoveryService.recoverExpiredRuns());
		assertEquals(JobRunStatus.RUNNING, jobRunRepository.findById(liveRun.getId()).orElseThrow().getStatus());
		JobRun recoveredRun = jobRunRepository.findById(deadRun.getId()).orElseThrow();
		assertEquals(JobRunStatus.PENDING, recoveredRun.getStatus());
		assertEquals(1L, jdbcTemplate.queryForObject(
				"SELECT count(*) FROM outbox_event WHERE aggregate_id = ?", Long.class, deadWorkerJob.getId()));
	}

	private static Job newJob(String name) {
		Job job = new Job();
		job.setTenantId("phase-four-recovery");
		job.setName(name);
		job.setScheduleType(ScheduleType.ONCE);
		job.setRunAt(Instant.now().plusSeconds(3600));
		job.setTargetUrl("https://example.test/hook");
		job.setPayload("{}");
		job.setStatus(JobStatus.COMPLETED);
		job.setNextRunAt(Instant.now().plusSeconds(3600));
		job.setMaxRetries(3);
		job.setTimeoutSeconds(30);
		job.setCreatedAt(Instant.now());
		return job;
	}

	private static JobRun runningRun(Job job, String workerId) {
		JobRun run = new JobRun();
		run.setJob(job);
		run.setScheduledFor(Instant.now().minusSeconds(1));
		run.setStartedAt(Instant.now().minusSeconds(1));
		run.setLeaseExpiresAt(Instant.now().plusSeconds(600));
		run.setStatus(JobRunStatus.RUNNING);
		run.setAttempt(1);
		run.setWorkerId(workerId);
		return run;
	}
}