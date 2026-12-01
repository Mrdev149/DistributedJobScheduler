# Scheduler Application Guide

## Purpose

This Spring Boot application stores scheduled jobs in PostgreSQL and dispatches due jobs through Kafka to workers. A worker sends an HTTP `POST` to the job's target URL and records the outcome as a job run. The REST API manages job definitions and exposes their run history.

## Main components and roles

These are operational roles in the system, not authenticated application roles:

| Component / actor | Responsibility |
| --- | --- |
| API client | Creates jobs, looks them up, pauses/resumes/cancels them, and checks run history. The caller supplies a `tenantId`, but the application does not authenticate callers or enforce tenant ownership. |
| REST API and `JobService` | Validates job requests, applies lifecycle changes, and reads job and run records. |
| Scheduler loop and `ClaimService` | Polls for due active jobs every second, claims up to 100 at a time, creates pending run records and outbox events in one transaction, and advances schedules. |
| Outbox relay, Kafka publisher, and broker | Relays committed outbox events to Kafka, waits for broker acknowledgement, and marks events sent. |
| `JobWorker` | Claims a run for execution, records worker/lease metadata, calls the executor, and updates run state or retries a failure. |
| PostgreSQL | Persists job definitions, scheduling state, run history, and migration-managed schema. |
| Target webhook | Receives the job payload as an HTTP JSON `POST`; its response determines whether that attempt succeeds. |

## End-to-end flow

1. **Create a job.** A client sends `POST /jobs` with a tenant ID, name, schedule, target URL, and optional payload, retry limit, and timeout. The API validates the request and stores an `ACTIVE` job. Defaults are three retries and a 30-second timeout.
2. **Find due work.** Every second, the scheduler asks PostgreSQL for up to 100 active jobs whose `next_run_at` is due. The query orders by due time and ID and uses `FOR UPDATE SKIP LOCKED`, so concurrent scheduler instances can claim different rows.
3. **Record and advance.** In a database transaction, the claim service creates a `PENDING` run, inserts a `NEW` outbox event containing its message, and advances the job's next time. A one-time job is marked `COMPLETED` at this point; completion describes the schedule being consumed, not the webhook result.
4. **Publish.** After the transaction commits, the outbox relay claims `NEW` events with `FOR UPDATE SKIP LOCKED`, publishes each JSON `JobDueMessage` to Kafka using the job ID as its key, waits for broker acknowledgement, and marks the event `SENT`. An unpublished event remains available for a later relay poll or app restart.
5. **Execute.** A Kafka worker conditionally changes the run from `PENDING` (or retryable `FAILED`) to `RUNNING`, records its worker ID and lease expiry, then sends the webhook request. The HTTP connect and read timeouts use the job's configured timeout.
6. **Record outcome.** A successful HTTP response marks the run `SUCCESS`. A failed request records `FAILED` and can be retried; exhausted runs are marked `DEAD`. Duplicate deliveries that cannot claim a run because it is already in a terminal or running state are ignored.
7. **Inspect history.** Clients use the job and run endpoints to read the current schedule/status and individual attempt outcomes, including recorded error messages.

For `FIXED_RATE`, the next time is calculated from the previous scheduled time plus `intervalSeconds` (minimum five seconds), rather than from when execution completes. If the scheduler falls behind, overdue intervals may be processed on successive polls. `ONCE` requires a future `runAt`. Although `CRON` exists in the enum and database constraint, job creation currently rejects it as unsupported.

## Key features and behavior

### Job lifecycle

- Job states are `ACTIVE`, `PAUSED`, `CANCELLED`, and `COMPLETED`.
- Only active jobs are scheduled. Pause and resume are valid only from `ACTIVE` and `PAUSED`, respectively. Cancellation is a soft state change and is allowed from either of those states.
- Pausing or cancelling does not undo a run that has already been claimed and published.

### Run tracking and retries

- Each scheduled occurrence has its own `job_run` record with scheduled/start/finish times, attempt count, worker ID, lease expiry, and error message.
- Run states are `PENDING`, `RUNNING`, `SUCCESS`, `FAILED`, and `DEAD`. Retrying a failed run increments its attempt number.
- Kafka retry topics use exponential backoff starting at two seconds and are configured for four total deliveries by default. A job's `maxRetries` counts retries in addition to the initial attempt; the Kafka delivery limit also caps actual attempts. Thus the default Kafka setting allows at most four deliveries even if a job requests more retries.
- HTTP error responses and request/transport errors are treated as failed attempts. Error messages are bounded before storage.

### Persistence and concurrency

- Flyway applies the SQL migrations; Hibernate validates the schema rather than generating it. PostgreSQL stores timestamps in UTC.
- The due-job query locks selected rows with `SKIP LOCKED`; a unique database constraint also prevents two runs for the same job and scheduled time.
- Worker leases are stored with a default duration of 300 seconds. Every 30 seconds, recovery resets expired `RUNNING` runs to `PENDING` and creates outbox events to enqueue them again.

## REST API quick reference

| Method and path | Purpose |
| --- | --- |
| `POST /jobs` | Create a scheduled webhook job; returns `201 Created`. |
| `GET /jobs?tenantId=...` | List jobs for the supplied tenant ID. |
| `GET /jobs/{id}` | Get a job by ID. |
| `POST /jobs/{id}/pause` | Pause an active job. |
| `POST /jobs/{id}/resume` | Resume a paused job. |
| `DELETE /jobs/{id}` | Cancel an active or paused job; returns `204 No Content`. |
| `GET /jobs/{id}/runs` | Get a job's run history. |

Example one-time job request:

```json
{
  "tenantId": "team-a",
  "name": "daily-report-hook",
  "scheduleType": "ONCE",
  "runAt": "2030-01-15T12:00:00Z",
  "targetUrl": "https://example.com/hooks/report",
  "payload": "{\"report\":\"daily\"}",
  "maxRetries": 3,
  "timeoutSeconds": 30
}
```

Invalid requests return `400`, missing resources return `404`, and invalid lifecycle transitions return `409`. Error responses include a status, message, and timestamp.

## Running locally

The project targets Java 21. Start the supporting services from the project root, then run the Spring Boot application separately:

```powershell
docker compose up -d
.\mvnw.cmd spring-boot:run
```

The Compose file starts PostgreSQL on port `5432` and Kafka on port `9092`; Flyway applies migrations when the application starts. Connection settings and scheduler options can be overridden with the environment variables and properties in `src/main/resources/application.yaml`. Kafka-backed scheduling is enabled by default and can be disabled with `SCHEDULER_KAFKA_ENABLED=false`.

## Current boundaries and operational cautions

- Delivery is at-least-once. Conditional run-state updates suppress duplicate Kafka deliveries, but a webhook's external side effects may repeat if a worker completes the request and stops before recording `SUCCESS`.
- `tenantId` is not an authorization boundary: there is no authentication/authorization layer, and most operations address jobs by global ID. Protect the API and enforce tenant access in deployments that require isolation.
- The create-job API accepts a caller-provided webhook URL. Production deployments should restrict outbound destinations and apply suitable authentication and network controls.

## Code map

- `controller/JobController.java` — REST endpoints.
- `service/JobService.java` — job validation and lifecycle operations.
- `service/ClaimService.java`, `service/JobProcessingService.java`, and `service/RecoveryService.java` — due-job claiming, outbox creation, and expired-run recovery.
- `infrastructure/SchedulerLoop.java`, `OutboxRelay.java`, `RecoveryJob.java`, `KafkaJobPublisher.java`, and `JobWorker.java` — polling, acknowledged Kafka delivery, lease recovery, and consumption.
- `infrastructure/HttpJobExecutor.java` and `service/RunStateService.java` — webhook invocation and run-state updates.
- `repository/` and `domain/` — persistence queries and core job/run models.
- `src/main/resources/application.yaml` and `db/migration/` — runtime configuration and database schema migrations.