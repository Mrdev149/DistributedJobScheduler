CREATE TABLE job (
    id BIGSERIAL PRIMARY KEY,
    tenant_id VARCHAR(64) NOT NULL,
    name VARCHAR(200) NOT NULL,
    schedule_type VARCHAR(20) NOT NULL CHECK (schedule_type IN ('ONCE', 'FIXED_RATE', 'CRON')),
    run_at TIMESTAMPTZ,
    interval_seconds BIGINT,
    cron_expression VARCHAR(100),
    target_url VARCHAR(2000) NOT NULL,
    payload TEXT,
    status VARCHAR(20) NOT NULL CHECK (status IN ('ACTIVE', 'PAUSED', 'CANCELLED', 'COMPLETED')),
    next_run_at TIMESTAMPTZ,
    max_retries INT NOT NULL DEFAULT 3 CHECK (max_retries >= 0),
    timeout_seconds INT NOT NULL DEFAULT 30 CHECK (timeout_seconds > 0),
    version BIGINT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_job_active_next_run_at ON job (next_run_at) WHERE status = 'ACTIVE';

CREATE TABLE job_run (
    id BIGSERIAL PRIMARY KEY,
    job_id BIGINT NOT NULL REFERENCES job (id),
    scheduled_for TIMESTAMPTZ NOT NULL,
    started_at TIMESTAMPTZ,
    finished_at TIMESTAMPTZ,
    status VARCHAR(20) NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'RUNNING', 'SUCCESS', 'FAILED', 'DEAD')),
    attempt INT NOT NULL DEFAULT 1 CHECK (attempt > 0),
    worker_id VARCHAR(100),
    error_message TEXT,
    CONSTRAINT uq_job_run_job_id_scheduled_for UNIQUE (job_id, scheduled_for)
);

CREATE INDEX idx_job_run_job_scheduled_for ON job_run (job_id, scheduled_for DESC);