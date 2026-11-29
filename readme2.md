# Phase 2 Change Summary

This document summarizes the completed Phase 2 Kafka execution flow and its current boundaries.

## Changes made

- Added `spring-kafka` and `spring-retry` dependencies.
- Added Kafka configuration in `application.yaml`: JSON message serialization, consumer settings, an idempotent producer, topic `job.due`, a Kafka enable flag, retry-attempt configuration, worker identity, and a 300-second lease duration.
- Added a single-node Kafka 3.8 KRaft broker to `docker-compose.yml`, exposed on port `9092`.
- Added Flyway migration `V2__add_job_run_lease.sql` and mapped `lease_expires_at` on `JobRun` so a running job can have a time-bounded worker lease.
- Renamed the due-job repository query to `claimDueJobs`; it continues to select due active jobs using `FOR UPDATE SKIP LOCKED`.
- Expanded `JobRunRepository` with conditional run-state updates: claim a pending or failed run as running, record its worker and lease, increment attempts when retrying a failed run, and mark runs successful, failed, or dead while clearing the lease.
- Added the `JobDueMessage` data record for the run/job identifiers and HTTP execution settings. Changed `JobExecutor` and `HttpJobExecutor` to accept this message and use its URL, payload, and timeout.
- Added `ClaimService` to create pending runs and advance schedules within the row-locking transaction. The scheduler publishes resulting messages only after the claim transaction commits.
- Added `JobPublisher` and `KafkaJobPublisher`, which publish JSON keyed by job id and wait for Kafka acknowledgements; Kafka creates the three-partition `job.due` topic.
- Replaced synchronous webhook processing with `JobWorker`. It conditionally claims runs, records worker leases, marks success/failure, applies exponential Kafka retry topics, honors per-job retry limits up to the configured Kafka delivery count, and marks exhausted runs `DEAD` from the DLT handler.
- Added a test-profile mock webhook endpoint with a configurable failure rate and tests for dispatch, duplicate-message skipping, retry/dead-letter handling, run-state transitions, and claiming.

## Current status

Phase 2's Kafka publish/consume flow is implemented. Publishing follows the database claim commit and worker updates are idempotent, but the handoff is not yet crash-safe: the outbox relay and expired-lease recovery are Phase 3 work. Kafka retry topics allow four total deliveries by default; jobs configured above that Kafka limit are still bounded by the topic configuration.