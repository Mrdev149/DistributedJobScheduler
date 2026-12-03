# Phase 3 manual acceptance checks

These procedures use the `test` profile, PostgreSQL and Kafka from Docker Compose, and two app instances on ports 8080 and 8081. The production/default worker lease is 300 seconds; `application-test.yaml` sets it to 30 seconds. `RecoveryJob` polls every 30 seconds by default. The `delaySeconds` and `failureRate` parameters are available only in the `test` profile.

## Start the services and two app instances

From the project root:

```powershell
docker compose up -d postgres kafka
```

Open two PowerShell windows. In the first window start instance 8080:

```powershell
$env:SPRING_PROFILES_ACTIVE = 'test'
$env:SCHEDULER_WORKER_ID = 'worker-8080'
$env:SCHEDULER_OUTBOX_RELAY_ENABLED = 'false'
.\mvnw.cmd 'spring-boot:run' '-Dspring-boot.run.arguments=--server.port=8080'
```

In the second window start instance 8081:

```powershell
$env:SPRING_PROFILES_ACTIVE = 'test'
$env:SCHEDULER_WORKER_ID = 'worker-8081'
$env:SCHEDULER_OUTBOX_RELAY_ENABLED = 'false'
.\mvnw.cmd 'spring-boot:run' '-Dspring-boot.run.arguments=--server.port=8081'
```

The relay is disabled initially only to make acceptance check (a) deterministic. For checks (b) and (c), set `SCHEDULER_OUTBOX_RELAY_ENABLED` to `true` in both windows and restart both instances. The default is `true` when the variable is unset.

## a) Stop after claim, before publish; restart without losing work

With both instances running and the relay disabled, create a one-time job due soon. The request is accepted only if `runAt` is in the future:

```powershell
$runAt = (Get-Date).ToUniversalTime().AddSeconds(20).ToString('o')
$body = @{
    tenantId = 'phase3-manual'
    name = 'phase3-outbox-restart'
    scheduleType = 'ONCE'
    runAt = $runAt
    targetUrl = 'http://localhost:8080/test/mock-webhook'
    payload = '{}'
    maxRetries = 3
    timeoutSeconds = 120
} | ConvertTo-Json
$job = Invoke-RestMethod -Method Post -Uri 'http://localhost:8080/jobs' -ContentType 'application/json' -Body $body
$jobId = $job.id
```

Wait for the scheduler to claim the job. Confirm it has a `PENDING` run and an unpublished `NEW` outbox row:

```powershell
docker compose exec postgres psql -U scheduler -d scheduler -c "SELECT j.id, j.name, r.id AS run_id, r.status AS run_status, o.status AS outbox_status FROM job j JOIN job_run r ON r.job_id = j.id JOIN outbox_event o ON o.aggregate_id = j.id WHERE j.id = $jobId;"
```

When the query shows `PENDING` and `NEW`, press `Ctrl+C` in both app windows before enabling the relay. This reproduces a process stop after the claim transaction committed but before publish. Set `$env:SCHEDULER_OUTBOX_RELAY_ENABLED = 'true'` in both windows and restart the same commands. Poll until the run and its outbox row are complete:

```powershell
docker compose exec postgres psql -U scheduler -d scheduler -c "SELECT status, count(*) FROM outbox_event WHERE aggregate_id = $jobId GROUP BY status;"
docker compose exec postgres psql -U scheduler -d scheduler -c "SELECT status, count(*) FROM job_run WHERE job_id = $jobId GROUP BY status;"
```

Pass: the job has exactly one run with `SUCCESS`, and every outbox row for that job is `SENT`. No committed claim is lost across the restart.

## b) Kill a worker while the webhook is delayed; recover and finish

Run both instances with the relay enabled. Create a one-time job using a delay longer than the 30-second test-profile lease, and a request timeout longer than the delay:

```powershell
$runAt = (Get-Date).ToUniversalTime().AddSeconds(20).ToString('o')
$body = @{
    tenantId = 'phase3-manual'
    name = 'phase3-worker-recovery'
    scheduleType = 'ONCE'
    runAt = $runAt
    targetUrl = 'http://localhost:8080/test/mock-webhook?failureRate=0&delaySeconds=90'
    payload = '{}'
    maxRetries = 3
    timeoutSeconds = 180
} | ConvertTo-Json
$job = Invoke-RestMethod -Method Post -Uri 'http://localhost:8080/jobs' -ContentType 'application/json' -Body $body
$jobId = $job.id
```

Wait until the database shows `RUNNING`, note `worker_id`, then press `Ctrl+C` in that worker's app window while the webhook request is still in its 90-second delay:

```powershell
docker compose exec postgres psql -U scheduler -d scheduler -c "SELECT r.id, r.status, r.worker_id, r.lease_expires_at, now() FROM job_run r WHERE r.job_id = $jobId;"
```

If the killed worker was instance 8080, restart it promptly on port 8080 because it also hosts this test webhook URL; keep instance 8081 running. `RecoveryJob` on a live instance detects the expired lease on its next 30-second poll, changes the run to `PENDING`, and adds a recovery outbox event. The relay publishes it, and an available worker should finish it. Recovery is asynchronous: allow up to about 60 seconds for lease expiry plus the next recovery poll, then allow time for the 90-second webhook request.

Poll run and outbox state:

```powershell
docker compose exec postgres psql -U scheduler -d scheduler -c "SELECT r.id, r.status, r.worker_id, r.lease_expires_at FROM job_run r WHERE r.job_id = $jobId;"
docker compose exec postgres psql -U scheduler -d scheduler -c "SELECT status, count(*) FROM outbox_event WHERE aggregate_id = $jobId GROUP BY status;"
```

Pass: the expired run is observed returning to `PENDING` during recovery, an outbox event is created and ultimately `SENT`, and the one job run ultimately reaches `SUCCESS`.

## c) Verify no duplicate runs for one-time jobs

With both instances running and the relay enabled, submit multiple one-time jobs for the same future instant:

```powershell
$runAt = (Get-Date).ToUniversalTime().AddSeconds(20).ToString('o')
1..20 | ForEach-Object {
    $body = @{
        tenantId = 'phase3-manual'
        name = "phase3-dedup-$_"
        scheduleType = 'ONCE'
        runAt = $runAt
        targetUrl = 'http://localhost:8080/test/mock-webhook?failureRate=0'
        payload = '{}'
        maxRetries = 3
        timeoutSeconds = 30
    } | ConvertTo-Json
    Invoke-RestMethod -Method Post -Uri 'http://localhost:8080/jobs' -ContentType 'application/json' -Body $body
}
```

Wait until all 20 jobs have one successful run. These two queries must return no rows:

```powershell
docker compose exec postgres psql -U scheduler -d scheduler -c "SELECT j.id, j.name, count(r.id) FROM job j JOIN job_run r ON r.job_id = j.id WHERE j.name LIKE 'phase3-dedup-%' GROUP BY j.id, j.name HAVING count(r.id) > 1;"
docker compose exec postgres psql -U scheduler -d scheduler -c "SELECT r.job_id, r.scheduled_for, count(*) FROM job_run r JOIN job j ON j.id = r.job_id WHERE j.name LIKE 'phase3-dedup-%' GROUP BY r.job_id, r.scheduled_for HAVING count(*) > 1;"
```

Pass: the 20 selected jobs each have exactly one `SUCCESS` run, neither query finds duplicates, and their outbox rows are all `SENT`.