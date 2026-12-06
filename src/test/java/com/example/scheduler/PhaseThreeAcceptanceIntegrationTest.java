package com.example.scheduler;

import com.example.scheduler.domain.Job;
import com.example.scheduler.domain.JobRun;
import com.example.scheduler.domain.JobRunStatus;
import com.example.scheduler.domain.JobStatus;
import com.example.scheduler.domain.ScheduleType;
import com.example.scheduler.repository.JobRepository;
import com.example.scheduler.repository.JobRunRepository;
import com.example.scheduler.service.ClaimService;
import com.example.scheduler.service.JobService;
import com.example.scheduler.service.OutboxRelayService;
import com.example.scheduler.service.RecoveryService;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
		"scheduler.loop.enabled=false",
		"scheduler.outbox.relay.enabled=false",
		"scheduler.recovery.fixed-delay-ms=3600000"
})
@ActiveProfiles("test")
class PhaseThreeAcceptanceIntegrationTest {
	@Container
	static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

	@Container
	static final KafkaContainer KAFKA = new KafkaContainer(DockerImageName.parse("apache/kafka:3.8.0"));

	@Container
	static final GenericContainer<?> REDIS = new GenericContainer<>(DockerImageName.parse("redis:7.4-alpine"))
			.withExposedPorts(6379);

	@DynamicPropertySource
	static void configureDatabase(DynamicPropertyRegistry registry) {
		registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
		registry.add("spring.datasource.username", POSTGRES::getUsername);
		registry.add("spring.datasource.password", POSTGRES::getPassword);
		registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
		registry.add("spring.kafka.consumer.group-id", () -> "phase-three-acceptance-workers");
		registry.add("spring.data.redis.host", REDIS::getHost);
		registry.add("spring.data.redis.port", REDIS::getFirstMappedPort);
	}

	@LocalServerPort
	private int port;

	@Autowired
	private ClaimService claimService;

	@Autowired
	private RecoveryService recoveryService;

	@Autowired
	private JobService jobService;

	@Autowired
	private OutboxRelayService outboxRelayService;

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
	void committedOutboxEventCanBeRelayedAndTheWorkerCompletesTheRun() throws Exception {
		Job job = dueJob("outbox-replay");
		job.setTargetUrl(mockWebhookUrl(0, 0));
		job = jobRepository.save(job);

		assertEquals(1, claimService.claimDueJobs());
		assertEquals("NEW", jdbcTemplate.queryForObject(
				"SELECT status FROM outbox_event WHERE aggregate_id = ?", String.class, job.getId()));
		assertEquals(1, outboxRelayService.publishPendingEvents());

		Long runId = jobRunRepository.findAllForJob(job.getId()).getFirst().getId();
		await(() -> "SUCCESS".equals(jdbcTemplate.queryForObject(
				"SELECT status FROM job_run WHERE id = ?", String.class, runId)),
				Duration.ofSeconds(20), "The Kafka worker should complete the relayed run");
		assertEquals("SENT", jdbcTemplate.queryForObject(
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

	@Test
	void recoveredExpiredRunIsRequeuedAndFinishesSuccessfully() throws Exception {
		Job job = dueJob("recovery-execution");
		job.setTargetUrl(mockWebhookUrl(0, 0));
		job = jobRepository.save(job);
		JobRun run = new JobRun();
		run.setJob(job);
		run.setScheduledFor(Instant.now().minusSeconds(60));
		run.setStartedAt(Instant.now().minusSeconds(60));
		run.setLeaseExpiresAt(Instant.now().minusSeconds(10));
		run.setStatus(JobRunStatus.RUNNING);
		run.setAttempt(1);
		run.setWorkerId("stopped-worker");
		JobRun savedRun = jobRunRepository.save(run);

		assertEquals(1, recoveryService.recoverExpiredRuns());
		assertEquals(JobRunStatus.PENDING, jobRunRepository.findById(savedRun.getId()).orElseThrow().getStatus());
		assertEquals(1, outboxRelayService.publishPendingEvents());

		await(() -> "SUCCESS".equals(jdbcTemplate.queryForObject(
				"SELECT status FROM job_run WHERE id = ?", String.class, savedRun.getId())),
				Duration.ofSeconds(20), "The recovered run should finish successfully");
		assertEquals(1, jobRunRepository.findAllForJob(job.getId()).size());
	}

	@Test
	void repeatedClaimsDoNotCreateDuplicateRunsForAnOccurrence() {
		Job job = jobRepository.save(dueJob("duplicate-claim"));

		assertEquals(1, claimService.claimDueJobs());
		assertEquals(0, claimService.claimDueJobs());
		assertEquals(1, jobRunRepository.findAllForJob(job.getId()).size());
		assertEquals(0, jdbcTemplate.queryForObject(
				"SELECT count(*) FROM (SELECT job_id, scheduled_for FROM job_run " +
						"GROUP BY job_id, scheduled_for HAVING count(*) > 1) duplicates", Integer.class));

		JobRun duplicateRun = new JobRun();
		duplicateRun.setJob(job);
		duplicateRun.setScheduledFor(jobRunRepository.findAllForJob(job.getId()).getFirst().getScheduledFor());
		duplicateRun.setStatus(JobRunStatus.PENDING);
		duplicateRun.setAttempt(1);
		assertThrows(DataIntegrityViolationException.class, () -> jobRunRepository.saveAndFlush(duplicateRun));
		assertEquals(1, jobRunRepository.findAllForJob(job.getId()).size());
	}

	@Test
	void fixedRateJobsAdvanceEveryTenSecondsAndPauseStopsFurtherRuns() {
		Job job = jobRepository.save(fixedRateJob("fixed-rate-pause"));
		Instant scheduledFor = jobRepository.findById(job.getId()).orElseThrow().getNextRunAt();

		assertEquals(1, claimService.claimDueJobs());
		assertEquals(1, claimService.claimDueJobs());
		assertEquals(2, jobRunRepository.findAllForJob(job.getId()).size());
		assertEquals(scheduledFor.plusSeconds(10), jobRunRepository.findAllForJob(job.getId()).getFirst().getScheduledFor());
		assertEquals(scheduledFor.plusSeconds(20),
				jobRepository.findById(job.getId()).orElseThrow().getNextRunAt());
		assertEquals(JobStatus.ACTIVE, jobRepository.findById(job.getId()).orElseThrow().getStatus());

		assertEquals(JobStatus.PAUSED, jobService.pauseJob(job.getId(), job.getTenantId()).status());
		jdbcTemplate.update("UPDATE job SET next_run_at = now() - interval '1 second' WHERE id = ?", job.getId());
		assertEquals(0, claimService.claimDueJobs());
		assertEquals(2, jobRunRepository.findAllForJob(job.getId()).size());
	}

	@Test
	void pausedAndCancelledJobsAreNeverClaimed() {
		Job pausedJob = dueJob("already-paused");
		pausedJob.setStatus(JobStatus.PAUSED);
		Job cancelledJob = dueJob("already-cancelled");
		cancelledJob.setStatus(JobStatus.CANCELLED);
		jobRepository.saveAll(List.of(pausedJob, cancelledJob));

		assertEquals(0, claimService.claimDueJobs());
		assertTrue(jobRunRepository.findAllForJob(pausedJob.getId()).isEmpty());
		assertTrue(jobRunRepository.findAllForJob(cancelledJob.getId()).isEmpty());
	}

	private String mockWebhookUrl(int failureRate, int delaySeconds) {
		return "http://localhost:" + port + "/test/mock-webhook?failureRate=" + failureRate
				+ "&delaySeconds=" + delaySeconds;
	}

	private static void await(BooleanSupplier condition, Duration timeout, String failureMessage)
			throws InterruptedException {
		long deadline = System.nanoTime() + timeout.toNanos();
		while (System.nanoTime() < deadline) {
			if (condition.getAsBoolean()) {
				return;
			}
			Thread.sleep(100);
		}
		assertTrue(condition.getAsBoolean(), failureMessage);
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

	private static Job fixedRateJob(String name) {
		Job job = dueJob(name);
		job.setScheduleType(ScheduleType.FIXED_RATE);
		job.setRunAt(null);
		job.setIntervalSeconds(10L);
		return job;
	}
}