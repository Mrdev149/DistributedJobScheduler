# Distributed Job Scheduler

A multi-tenant job scheduler that lets users schedule HTTP webhooks to run at a specific time or repeatedly at fixed intervals. Users can create, pause, resume, and cancel jobs through REST APIs, as well as track their execution history. The scheduler uses Kafka to process jobs asynchronously and PostgreSQL to manage job scheduling and prevent duplicate executions. API-key-based authentication keeps each tenant's data isolated, while a transactional outbox helps ensure scheduled jobs are reliably sent for processing.

## Tech stack

- **Java 21** and **Spring Boot 3.5** for the application and REST API.
  - **Spring Web, Validation, and Security** for HTTP endpoints, request validation, and API-key authentication.
  - **PostgreSQL 16** for jobs, run history, and the transactional outbox; **Spring Data JPA** and **Flyway** provide persistence and schema migrations.
  - **Apache Kafka 3.8** for asynchronous job delivery, worker retries, and dead-letter handling.
  - **Redis 7.4** for tenant rate limiting and worker heartbeats.
  - **Spring Boot Actuator and Micrometer** for health checks and scheduler metrics.
  - **Maven** for builds; **Testcontainers** for integration tests against PostgreSQL, Kafka, and Redis.
  - **Docker Compose** for the local PostgreSQL, Kafka, and Redis services.

## Architecture

```mermaid
flowchart LR
  Client[API client] -->|X-API-Key| Auth[API-key auth<br/>tenant resolution]
  Auth --> API[Job REST API]
  API --> Svc[Job services]
  API --> Metrics[Actuator / Micrometer]
  Svc -->|create / pause / cancel| PG[(PostgreSQL<br/>jobs, runs, outbox)]
  Svc -->|rate limit| Redis[(Redis<br/>rate limits + heartbeats)]

  subgraph Instance["App instance (x N)"]
    Loop[Scheduler loop] -->|claim due jobs<br/>SKIP LOCKED| PG
    Relay[Outbox relay]
    Worker[Job worker]
    Recovery[Lease and heartbeat recovery]
  end

  PG -->|transactional event| Relay
  Relay --> Kafka[(Kafka<br/>job.due, retry topics, DLT)]
  Kafka --> Worker
  Worker -->|conditional update,<br/>record result| PG
  Worker -->|heartbeat| Redis
  Worker -->|HTTP POST| Hook[Customer webhook]
  Recovery -->|reset expired runs,<br/>enqueue via outbox| PG
  Recovery -->|read heartbeats| Redis
```

The API resolves tenant identity from the API key on the server. Job lookups and state changes are scoped by both job ID and authenticated tenant ID, so a client cannot select another tenant through a request parameter or body field. The scheduler claims due jobs in PostgreSQL and records each run and its outbox event in the same transaction. The outbox relay publishes events to Kafka; workers make the webhook request and record the run result. Recovery handles work left behind by interrupted workers. Metrics include run-state counters, claim-latency timers, and the current unpublished outbox backlog.

## How to use the application

### Requirements

- Java 21
  - Docker Desktop (or another Docker Compose-compatible runtime)

### Start the local dependencies

From the project root, start PostgreSQL, Kafka, and Redis:

```powershell
docker compose up -d postgres kafka redis
```

The application connects to these services on `localhost` by default. The Compose file uses local development credentials for PostgreSQL (`scheduler` / `scheduler`); do not use these credentials for a production deployment.

### Configure an API key and run the application

Configure at least one API-key-to-tenant mapping in the environment. The variable suffix is the tenant ID, and the value is its secret API key:

```powershell
$env:SCHEDULER_SECURITY_API_KEYS_ACME = 'replace-with-a-long-random-secret'
```
The default profile contains no usable API keys and fails closed for__ protected endpoints. The keys in `src/main/resources/application-test.yaml` (`integration-test-api-key`, `another-test-api-key`, and `phase3-manual-api-key`) are fake local test keys only; they must never be used outside the `test` profile.

Start the application in another terminal:

```powershell
.\mvnw.cmd spring-boot:run
```

Check that it is available:

```powershell
Invoke-RestMethod -Uri 'http://localhost:8080/actuator/health'
```

### Create a job

Create a one-time job by sending `POST /jobs` with the API key. `runAt` must be a future timestamp in ISO-8601 format; the tenant is inferred from the key, so do not include `tenantId` in the request body.

#### Using Postman

1. Set the method to `POST` and the URL to `http://localhost:8080/jobs`.
2. Under **Headers**, add `X-API-Key` with the API key configured above.
3. Under **Body**, select **raw** and **JSON**, then enter this request. Replace `runAt` with a future ISO-8601 timestamp in UTC:

```json
{
  "name": "example-job",
  "scheduleType": "ONCE",
  "runAt": "2030-01-01T12:00:00Z",
  "targetUrl": "https://example.test/webhook",
  "payload": "{\"event\":\"example\"}"
}
```

4. Select **Send**. The response includes the created job's `id`.

#### Using PowerShell

Run this in the same PowerShell session where you set the API key. The command schedules the job for one minute from now:

```powershell
$runAt = (Get-Date).ToUniversalTime().AddMinutes(1).ToString('o')
$job = @{
    name = 'example-job'
    scheduleType = 'ONCE'
    runAt = $runAt
    targetUrl = 'https://example.test/webhook'
    payload = '{"event":"example"}'
}
$json = $job | ConvertTo-Json

Invoke-RestMethod -Method Post `
    -Uri 'http://localhost:8080/jobs' `
    -Headers @{ 'X-API-Key' = $env:SCHEDULER_SECURITY_API_KEYS_ACME } `
    -ContentType 'application/json' `
    -Body $json
```

The other currently supported schedule is `FIXED_RATE`. Set `intervalSeconds` to an integer of at least 5; for example, a recurring request uses `scheduleType = 'FIXED_RATE'` and `intervalSeconds = 60` instead of `runAt`. Although `CRON` is present in the schedule enum, cron scheduling is not currently supported and requests using it are rejected. Optional `maxRetries` and `timeoutSeconds` configure webhook execution; defaults are 3 retries and a 30-second timeout.

### Manage jobs

All job endpoints require the `X-API-Key` header and operate only on jobs owned by the tenant identified by that key. Replace `<job-id>` below with the `id` returned when creating a job:

| Request | Purpose |
| --- | --- |
| `GET /jobs` | List this tenant's jobs. |
| `GET /jobs/<job-id>` | Get a job. |
| `POST /jobs/<job-id>/pause` | Pause an active job. |
| `POST /jobs/<job-id>/resume` | Resume a paused job. |
| `DELETE /jobs/<job-id>` | Cancel an active or paused job. |
| `GET /jobs/<job-id>/runs` | View the job's execution history. |

For example, list the authenticated tenant's jobs:

```powershell
Invoke-RestMethod -Uri 'http://localhost:8080/jobs' `
    -Headers @{ 'X-API-Key' = $env:SCHEDULER_SECURITY_API_KEYS_ACME }
```

The optional `tenantId` query parameter is not part of the API contract and cannot change the selected tenant. Missing or invalid keys return `401`.

## Design decisions

1. **PostgreSQL `SKIP LOCKED` instead of a Redis lock:** claiming and state changes happen in one database transaction, and database locks disappear if a node crashes.
   2. **Unique `(job_id, scheduled_for)` constraint:** PostgreSQL guarantees that each scheduled occurrence has at most one run.
   3. **Conditional worker updates:** a worker can start only an eligible run, making at-least-once Kafka delivery idempotent.
   4. **Transactional outbox:** the job claim and event are committed together, avoiding a gap between database changes and Kafka publication.
   5. **Database time:** due-job decisions use PostgreSQL time so nodes with different local clocks agree.
   6. **Interfaces for external systems:** Kafka, HTTP, and Redis integrations can be replaced or faked without changing business logic.

## Metrics

The following meters are available from the authenticated Actuator metrics endpoint (`GET /actuator/metrics/{name}`):

- `scheduler.runs`, tagged with the run `status`.
  - `scheduler.claim.latency`, a timer around scheduler claim batches.
  - `scheduler.outbox.backlog`, the current number of `NEW` outbox events.

Health and metrics are the only exposed Actuator endpoints. Metrics access requires a configured API key.

## Verify

Run the complete verification suite (integration tests use Testcontainers for PostgreSQL, Kafka, and Redis):

```powershell
.\mvnw.cmd verify
```