package com.example.scheduler;

import com.example.scheduler.domain.Job;
import com.example.scheduler.domain.JobRun;
import com.example.scheduler.domain.JobRunStatus;
import com.example.scheduler.domain.JobStatus;
import com.example.scheduler.domain.ScheduleType;
import com.example.scheduler.repository.JobRepository;
import com.example.scheduler.repository.JobRunRepository;
import com.example.scheduler.service.ClaimService;
import com.example.scheduler.service.RecoveryService;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Instant;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Testcontainers(disabledWithoutDocker = true)
@SpringBootTest(properties = "scheduler.kafka.enabled=false")
@ActiveProfiles("test")
class PhaseThreeAcceptanceIntegrationTest {
	@Container
	static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

	@DynamicPropertySource
	static void configureDatabase(DynamicPropertyRegistry registry) {
		registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
		registry.add("spring.datasource.username", POSTGRES::getUsername);
		registry.add("spring.datasource.password", POSTGRES::getPassword);
	}

	@Autowired
	private ClaimService claimService;

	@Autowired
	private RecoveryService recoveryService;

	@Autowired
	private JobRepository jobRepository;

	@Autowired
	private JobRunRepository jobRunRepository;

	@Autowired
	private JdbcTemplate jdbcTemplate;

	@Autowired
	private ObjectMapper objectMapper;

	@BeforeEach
	void clearDatabase() {
		jdbcTemplate.update("DELETE FROM outbox_event");
		jobRunRepository.deleteAll();
		jobRepository.deleteAll();
	}

	@Test
	void claimingDueJobPersistsItsRunAndOutboxMessageTogether() throws Exception {
		Job job = jobRepository.save(dueJob("outbox-claim"));

		claimService.claimDueJobs();

		assertEquals(1, jobRunRepository.findAllForJob(job.getId()).size());
		Map<String, Object> event = jdbcTemplate.queryForMap(
				"SELECT topic, message_key, payload::text AS payload FROM outbox_event WHERE aggregate_id = ?", job.getId());
		assertEquals("job.due", event.get("topic"));
		assertEquals(job.getId().toString(), event.get("message_key"));
		JsonNode payload = objectMapper.readTree((String) event.get("payload"));
		assertTrue(payload.get("runId").asLong() > 0);
		assertEquals(job.getId(), payload.get("jobId").asLong());
		assertEquals("https://example.test/hook", payload.get("targetUrl").asText());
		assertEquals("NEW", jdbcTemplate.queryForObject(
				"SELECT status FROM outbox_event WHERE aggregate_id = ?", String.class, job.getId()));
	}

	@Test
	void recoveringExpiredRunResetsItsLeaseAndRequeuesIt() throws Exception {
		Job job = jobRepository.save(dueJob("expired-run"));
		JobRun run = new JobRun();
		run.setJob(job);
		run.setScheduledFor(Instant.now().minusSeconds(60));
		run.setStartedAt(Instant.now().minusSeconds(60));
		run.setLeaseExpiresAt(Instant.now().minusSeconds(10));
		run.setStatus(JobRunStatus.RUNNING);
		run.setAttempt(2);
		run.setWorkerId("stopped-worker");
		JobRun savedRun = jobRunRepository.save(run);

		assertEquals(1, recoveryService.recoverExpiredRuns());

		JobRun recoveredRun = jobRunRepository.findById(savedRun.getId()).orElseThrow();
		assertEquals(JobRunStatus.PENDING, recoveredRun.getStatus());
		assertNull(recoveredRun.getLeaseExpiresAt());
		assertNull(recoveredRun.getWorkerId());
		Map<String, Object> event = jdbcTemplate.queryForMap(
				"SELECT topic, message_key, payload::text AS payload FROM outbox_event WHERE aggregate_id = ?", job.getId());
		assertEquals("job.due", event.get("topic"));
		assertEquals(job.getId().toString(), event.get("message_key"));
		JsonNode payload = objectMapper.readTree((String) event.get("payload"));
		assertEquals(savedRun.getId(), payload.get("runId").asLong());
		assertEquals(job.getId(), payload.get("jobId").asLong());
		assertEquals(0, recoveryService.recoverExpiredRuns());
	}

	private static Job dueJob(String name) {
		Job job = new Job();
		job.setTenantId("phase-three");
		job.setName(name);
		job.setScheduleType(ScheduleType.ONCE);
		job.setRunAt(Instant.now().minusSeconds(10));
		job.setTargetUrl("https://example.test/hook");
		job.setPayload("{\"task\":\"run\"}");
		job.setStatus(JobStatus.ACTIVE);
		job.setNextRunAt(Instant.now().minusSeconds(10));
		job.setMaxRetries(3);
		job.setTimeoutSeconds(30);
		job.setCreatedAt(Instant.now());
		return job;
	}
}