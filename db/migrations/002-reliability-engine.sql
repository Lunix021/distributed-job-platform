-- Migration 002: Reliability Engine with Preflight Checks
-- Safe for execution on live tables; preserves existing jobs and users.

BEGIN;
SELECT pg_advisory_xact_lock(80723002);

-- ============================================================================
-- 0. Preflight Environment Validations (Schema-Aware)
-- ============================================================================

DO $$
BEGIN
    -- Verify base tables exist in current schema before attempting evolution
    IF to_regclass(CURRENT_SCHEMA || '.jobs') IS NULL THEN
        RAISE EXCEPTION 'Preflight check failed: table "%.jobs" does not exist. Apply 001-init.sql first.', CURRENT_SCHEMA;
    END IF;

    IF to_regclass(CURRENT_SCHEMA || '.users') IS NULL THEN
        RAISE EXCEPTION 'Preflight check failed: table "%.users" does not exist. Apply 001-init.sql first.', CURRENT_SCHEMA;
    END IF;

    -- Ensure required extension for UUID generation is present
    IF NOT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pgcrypto') THEN
        CREATE EXTENSION IF NOT EXISTS pgcrypto;
    END IF;
END $$;

-- ============================================================================
-- 1. Evolve 'jobs' table
-- ============================================================================

-- Client idempotency key to prevent double submissions
ALTER TABLE jobs
    ADD COLUMN IF NOT EXISTS idempotency_key VARCHAR(128);

-- Canonical SHA-256 hash of (type, priority, payload)
ALTER TABLE jobs
    ADD COLUMN IF NOT EXISTS payload_fingerprint VARCHAR(64);

-- Execution fencing token (UUID per lease acquisition)
ALTER TABLE jobs
    ADD COLUMN IF NOT EXISTS execution_token UUID;

-- Identity of worker holding the lease
ALTER TABLE jobs
    ADD COLUMN IF NOT EXISTS locked_by VARCHAR(120);

-- Absolute timestamp until which current worker lease is valid
ALTER TABLE jobs
    ADD COLUMN IF NOT EXISTS lease_expires_at TIMESTAMPTZ;

-- Timestamp of last successful worker heartbeat
ALTER TABLE jobs
    ADD COLUMN IF NOT EXISTS last_heartbeat_at TIMESTAMPTZ;

-- Structured error diagnostics (stack traces, codes, failure classifications)
ALTER TABLE jobs
    ADD COLUMN IF NOT EXISTS error_details JSONB;

-- Enforce client submission idempotency per user
CREATE UNIQUE INDEX IF NOT EXISTS idx_jobs_user_idempotency
    ON jobs (user_id, idempotency_key)
    WHERE idempotency_key IS NOT NULL;

-- Index for worker lease recovery and orphan reconciliation
CREATE INDEX IF NOT EXISTS idx_jobs_reconciler_sweep
    ON jobs (status, lease_expires_at)
    WHERE status IN ('queued', 'running');

-- ============================================================================
-- 2. Create 'outbox_events' with explicit Claim-and-Lease semantics
-- ============================================================================

CREATE TABLE IF NOT EXISTS outbox_events (
    id               BIGSERIAL PRIMARY KEY,
    event_type       VARCHAR(50)  NOT NULL,
    job_id           UUID         NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    payload          JSONB        NOT NULL,
    created_at       TIMESTAMPTZ  NOT NULL DEFAULT CURRENT_TIMESTAMP,
    dispatched       BOOLEAN      NOT NULL DEFAULT FALSE,
    dispatched_at    TIMESTAMPTZ,
    claim_token      UUID,
    lease_expires_at TIMESTAMPTZ,
    claimed_by       VARCHAR(120),
    attempts         INTEGER      NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    max_attempts     INTEGER      NOT NULL DEFAULT 10 CHECK (max_attempts > 0),
    last_error       TEXT,
    is_dead          BOOLEAN      NOT NULL DEFAULT FALSE,
    -- Invariant: An event cannot be marked both successfully dispatched and dead
    CONSTRAINT chk_outbox_dispatched_dead_exclusive CHECK (NOT (dispatched = TRUE AND is_dead = TRUE))
);

-- Index for fast claim sweep: undispatched, non-dead, claimable
CREATE INDEX IF NOT EXISTS idx_outbox_claimable
    ON outbox_events (id ASC)
    WHERE dispatched = FALSE AND is_dead = FALSE;

-- Index for dead-letter administration
CREATE INDEX IF NOT EXISTS idx_outbox_dead_letter
    ON outbox_events (created_at DESC)
    WHERE is_dead = TRUE;

-- Lookup by job_id
CREATE INDEX IF NOT EXISTS idx_outbox_job_id
    ON outbox_events (job_id);

-- ============================================================================
-- 3. Backfill existing 'queued' jobs into outbox
-- ============================================================================
INSERT INTO outbox_events (event_type, job_id, payload)
SELECT
    'job.created',
    j.id,
    jsonb_build_object(
        'jobId', j.id,
        'type', j.type,
        'priority', j.priority,
        'attempts', 3,
        'backoff', jsonb_build_object('type', 'exponential', 'delay', 1000)
    )
FROM jobs j
WHERE j.status = 'queued'
  AND NOT EXISTS (
      SELECT 1 FROM outbox_events oe WHERE oe.job_id = j.id
  );

COMMIT;
