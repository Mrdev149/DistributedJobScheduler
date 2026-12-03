package com.example.scheduler;

import com.example.scheduler.domain.Job;
import com.example.scheduler.domain.JobRun;
import com.example.scheduler.domain.JobStatus;
import com.example.scheduler.domain.ScheduleType;
import com.example.scheduler.repository.JobRepository;
import com.example.scheduler.repository.JobRunRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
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
import java.util.ArrayList;
import java.util.List;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
		properties = "scheduler.worker.id=acceptance-worker-one")
@ActiveProfiles("test")
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class PhaseTwoAcceptanceIntegrationTest {
	private static final int SUCCESS_JOB_COUNT = 200;
	private static final Duration ACCEPTANCE_TIMEOUT = Duration.ofSeconds(90);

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
		registry.add("spring.kafka.consumer.group-id", () -> "phase-two-acceptance-workers");
		registry.add("spring.data.redis.host", REDIS::getHost);
		registry.add("spring.data.redis.port", REDIS::getFirstMappedPort);
	}

	@LocalServerPort
	private int port;

	@Autowired
	private JobRepository jobRepository;

	@Autowired
	private JobRunRepository jobRunRepository;

	@Autowired
	private JdbcTemplate jdbcTemplate;

	@BeforeEach
	void clearDatabase() {
		jobRunRepository.deleteAll();
		jobRepository.deleteAll();
	}

	@Test
	void twoInstancesClaimOnceJobsAndRetryFailuresToDead() throws Exception {
		try (ConfigurableApplicationContext secondInstance = startSecondInstance()) {
			Thread.sleep(2_000);
			String successTargetUrl = "http://localhost:" + port + "/test/mock-webhook?failureRate=0";
			Instant scheduledFor = Instant.now().minusSeconds(2);
			List<Job> jobs = new ArrayList<>(SUCCESS_JOB_COUNT);
			for (int index = 0; index < SUCCESS_JOB_COUNT; index++) {
				jobs.add(newJob("acceptance-success-" + index, successTargetUrl, "{}", scheduledFor));
			}
			jobRepository.saveAll(jobs);

			await(() -> jdbcTemplate.queryForObject(
					"SELECT count(*) FROM job_run WHERE status = 'SUCCESS'", Long.class) == SUCCESS_JOB_COUNT,
					ACCEPTANCE_TIMEOUT, "All once jobs should succeed");

			assertEquals(SUCCESS_JOB_COUNT, jdbcTemplate.queryForObject(
					"SELECT count(*) FROM job_run", Long.class));
			assertEquals(0, jdbcTemplate.queryForObject(
					"SELECT count(*) FROM (SELECT job_id FROM job_run GROUP BY job_id HAVING count(*) > 1) duplicates",
					Long.class));
			assertEquals(SUCCESS_JOB_COUNT, jdbcTemplate.queryForObject(
					"SELECT count(*) FROM job WHERE name LIKE 'acceptance-success-%' AND status = 'COMPLETED'",
					Long.class));
			List<String> workers = jdbcTemplate.queryForList(
					"SELECT DISTINCT worker_id FROM job_run WHERE worker_id IS NOT NULL", String.class);
			assertTrue(workers.contains("acceptance-worker-one"), "The first instance should execute runs");
			assertTrue(workers.contains("acceptance-worker-two"), "The second instance should execute runs");

			String failedTargetUrl = "http://localhost:" + port + "/test/mock-webhook?failureRate=100";
			Job failingJob = jobRepository.save(newJob("acceptance-always-fails", failedTargetUrl,
					"{}", Instant.now().minusSeconds(2)));
			await(() -> {
				List<JobRun> runs = jobRunRepository.findAllForJob(failingJob.getId());
				return runs.size() == 1 && runs.getFirst().getStatus().name().equals("DEAD");
			}, ACCEPTANCE_TIMEOUT, "The always-failing job should reach DEAD");

			JobRun deadRun = jobRunRepository.findAllForJob(failingJob.getId()).getFirst();
			assertEquals("DEAD", deadRun.getStatus().name());
			assertEquals(4, deadRun.getAttempt());
		}
	}

	private ConfigurableApplicationContext startSecondInstance() {
		return new SpringApplicationBuilder(SchedulerApplication.class)
				.profiles("test")
				.run(
						"--server.port=0",
						"--spring.datasource.url=" + POSTGRES.getJdbcUrl(),
						"--spring.datasource.username=" + POSTGRES.getUsername(),
						"--spring.datasource.password=" + POSTGRES.getPassword(),
						"--spring.kafka.bootstrap-servers=" + KAFKA.getBootstrapServers(),
						"--spring.data.redis.host=" + REDIS.getHost(),
						"--spring.data.redis.port=" + REDIS.getFirstMappedPort(),
						"--spring.kafka.consumer.group-id=phase-two-acceptance-workers",
						"--scheduler.worker.id=acceptance-worker-two");
	}

	private static Job newJob(String name, String targetUrl, String payload, Instant scheduledFor) {
		Job job = new Job();
		job.setTenantId("phase-two-acceptance");
		job.setName(name);
		job.setScheduleType(ScheduleType.ONCE);
		job.setRunAt(scheduledFor);
		job.setTargetUrl(targetUrl);
		job.setPayload(payload);
		job.setStatus(JobStatus.ACTIVE);
		job.setNextRunAt(scheduledFor);
		job.setMaxRetries(3);
		job.setTimeoutSeconds(10);
		job.setCreatedAt(Instant.now());
		return job;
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
}