

-- 1. USERS
CREATE TABLE users (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),

    email VARCHAR(255) NOT NULL UNIQUE,

    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);


-- 2. WORKERS
CREATE TABLE workers (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),

    name VARCHAR(100) NOT NULL UNIQUE,

    status VARCHAR(20) NOT NULL DEFAULT 'OFFLINE'
        CHECK (status IN ('ONLINE', 'OFFLINE', 'UNHEALTHY')),

    cpu_capacity INTEGER NOT NULL
        CHECK (cpu_capacity > 0),

    memory_capacity BIGINT NOT NULL
        CHECK (memory_capacity > 0),

    last_heartbeat TIMESTAMPTZ,

    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);


-- 3. JOBS
CREATE TABLE jobs (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),

    user_id UUID NOT NULL
        REFERENCES users(id),

    job_type VARCHAR(100) NOT NULL,

    status VARCHAR(30) NOT NULL DEFAULT 'QUEUED'
        CHECK (
            status IN (
                'QUEUED',
                'SCHEDULED',
                'RUNNING',
                'COMPLETED',
                'FAILED',
                'RETRY_WAIT',
                'DEAD_LETTER',
                'CANCEL_REQUESTED',
                'CANCELLED'
            )
        ),

    priority SMALLINT NOT NULL DEFAULT 5
        CHECK (priority BETWEEN 1 AND 10),

    payload JSONB NOT NULL,

    result JSONB,

    max_attempts SMALLINT NOT NULL DEFAULT 3
        CHECK (max_attempts BETWEEN 1 AND 10),

    idempotency_key VARCHAR(255),

    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    completed_at TIMESTAMPTZ
);


-- 4. JOB ATTEMPTS
CREATE TABLE job_attempts (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),

    job_id UUID NOT NULL
        REFERENCES jobs(id),

    worker_id UUID
        REFERENCES workers(id) ON DELETE SET NULL,

    attempt_number SMALLINT NOT NULL
        CHECK (attempt_number > 0),

    status VARCHAR(20) NOT NULL
        CHECK (
            status IN (
                'RUNNING',
                'COMPLETED',
                'FAILED'
            )
        ),

    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    completed_at TIMESTAMPTZ,

    error_message TEXT,

    UNIQUE (job_id, attempt_number)
);

CREATE INDEX idx_jobs_status
ON jobs(status);

CREATE INDEX idx_jobs_user_created
ON jobs(user_id, created_at DESC);

CREATE INDEX idx_jobs_priority
ON jobs(priority);

CREATE INDEX idx_attempts_job
ON job_attempts(job_id);

CREATE INDEX idx_workers_status
ON workers(status);

CREATE UNIQUE INDEX idx_jobs_user_idempotency
ON jobs(user_id, idempotency_key)
WHERE idempotency_key IS NOT NULL;


