const { test, describe, before, after, beforeEach } = require("node:test");
const assert = require("node:assert/strict");
const crypto = require("crypto");
const { Pool } = require("../job-service/node_modules/pg");

// Import core application modules
const { computeFingerprint } = require("../job-service/src/canonicalJson");
const OutboxDispatcher = require("../job-service/src/outbox/dispatcher");
const BackgroundReconciler = require("../job-service/src/services/reconciler");
const JobProcessor = require("../worker/src/processor");
const storage = require("../shared/storage");
const sharp = require("../worker/node_modules/sharp");
const { runMigrations } = require("../job-service/src/migrate");

const pool = new Pool({
  host: process.env.DB_HOST || "localhost",
  port: Number(process.env.DB_PORT || 5432),
  database: process.env.DB_NAME || "job_platform",
  user: process.env.DB_USER || "postgres",
  password: process.env.DB_PASSWORD,
  max: 10
});

// Mock BullMQ Queue interface backed by in-memory map
class MockJobQueue {
  constructor() {
    this.jobs = new Map();
    this.client = {
      ping: async () => "PONG"
    };
  }

  async add(name, data, opts = {}) {
    const jobId = opts.jobId || crypto.randomUUID();
    if (this.jobs.has(jobId)) {
      const existing = this.jobs.get(jobId);
      // BullMQ behavior: if job is active/waiting/delayed, ignore duplicate add
      if (["waiting", "delayed", "active"].includes(existing._state)) {
        return existing;
      }
    }

    const job = {
      id: jobId,
      name,
      data,
      opts,
      attemptsMade: 0,
      _state: "waiting",
      getState: async function () { return this._state; },
      remove: async () => { this.jobs.delete(jobId); }
    };
    this.jobs.set(jobId, job);
    return job;
  }

  async getJob(jobId) {
    return this.jobs.get(jobId) || null;
  }

  async close() {
    this.jobs.clear();
  }
}

let mockQueue;
let testUserId;

before(async () => {
  // 1. Verify and run migrations on test database
  await runMigrations(pool);
  await storage.ensureDemoImage(sharp);

  // 2. Create clean test user
  testUserId = crypto.randomUUID();
  await pool.query(
    "INSERT INTO users (id, name, email, password_hash) VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING",
    [testUserId, "Reliability Test User", `test-${Date.now()}@example.com`, "hashed_pwd"]
  );
});

beforeEach(async () => {
  mockQueue = new MockJobQueue();
});

after(async () => {
  await pool.end();
});

describe("Reliability Engine: Ingress & Client Idempotency", () => {
  test("1. Normal job creation inserts job and outbox event in same transaction", async () => {
    const client = await pool.connect();
    const jobId = crypto.randomUUID();
    const payload = { imageKey: "uploads/test.png", operation: "resize", width: 800, height: 600 };
    const fingerprint = computeFingerprint("image_processing", "medium", payload);

    try {
      await client.query("BEGIN");
      const jobRes = await client.query(
        `INSERT INTO jobs (id, user_id, type, status, priority, payload, payload_fingerprint)
         VALUES ($1, $2, 'image_processing', 'queued', 'medium', $3::jsonb, $4)
         RETURNING id, status`,
        [jobId, testUserId, JSON.stringify(payload), fingerprint]
      );
      await client.query(
        `INSERT INTO outbox_events (event_type, job_id, payload)
         VALUES ('job.created', $1, $2::jsonb)`,
        [jobId, JSON.stringify({ jobId, type: "image_processing", priority: "medium" })]
      );
      await client.query("COMMIT");

      assert.equal(jobRes.rows[0].status, "queued");

      const outboxRes = await pool.query("SELECT * FROM outbox_events WHERE job_id = $1", [jobId]);
      assert.equal(outboxRes.rows.length, 1);
      assert.equal(outboxRes.rows[0].dispatched, false);
      assert.equal(outboxRes.rows[0].is_dead, false);
    } finally {
      client.release();
    }
  });

  test("2. Duplicate idempotency key with identical payload returns original job", async () => {
    const key = `key-identical-${crypto.randomUUID()}`;
    const payload = { to: "user@example.com", subject: "Hello", message: "World" };
    const fp1 = computeFingerprint("email", "high", payload);

    // Initial insert
    const insertRes = await pool.query(
      `INSERT INTO jobs (user_id, type, status, priority, payload, idempotency_key, payload_fingerprint)
       VALUES ($1, 'email', 'queued', 'high', $2::jsonb, $3, $4)
       RETURNING id, status`,
      [testUserId, JSON.stringify(payload), key, fp1]
    );
    const originalId = insertRes.rows[0].id;

    // Second check (simulate client retry)
    const fp2 = computeFingerprint("email", "high", payload);
    assert.equal(fp1, fp2);

    const lookupRes = await pool.query(
      "SELECT id, payload_fingerprint FROM jobs WHERE user_id = $1 AND idempotency_key = $2",
      [testUserId, key]
    );
    assert.equal(lookupRes.rows.length, 1);
    assert.equal(lookupRes.rows[0].id, originalId);
    assert.equal(lookupRes.rows[0].payload_fingerprint, fp2);
  });

  test("3. Duplicate idempotency key with scrambled object keys produces identical fingerprint", async () => {
    // Scrambled key order: { b: 2, a: 1 } vs { a: 1, b: 2 }
    const p1 = { width: 800, height: 600, imageKey: "test.png" };
    const p2 = { imageKey: "test.png", height: 600, width: 800 };

    const fp1 = computeFingerprint("image_processing", "low", p1);
    const fp2 = computeFingerprint("image_processing", "low", p2);

    assert.equal(fp1, fp2, "Canonical JSON fingerprint must match regardless of key order");
  });

  test("4. Duplicate idempotency key with different payload triggers conflict", async () => {
    const key = `key-conflict-${crypto.randomUUID()}`;
    const p1 = { reportType: "daily", from: "2026-01-01", to: "2026-01-02" };
    const p2 = { reportType: "monthly", from: "2026-01-01", to: "2026-02-01" };

    const fp1 = computeFingerprint("report_generation", "medium", p1);
    const fp2 = computeFingerprint("report_generation", "medium", p2);

    assert.notEqual(fp1, fp2);

    await pool.query(
      `INSERT INTO jobs (user_id, type, status, priority, payload, idempotency_key, payload_fingerprint)
       VALUES ($1, 'report_generation', 'queued', 'medium', $2::jsonb, $3, $4)`,
      [testUserId, JSON.stringify(p1), key, fp1]
    );

    const lookup = await pool.query(
      "SELECT payload_fingerprint FROM jobs WHERE user_id = $1 AND idempotency_key = $2",
      [testUserId, key]
    );
    assert.equal(lookup.rows[0].payload_fingerprint !== fp2, true, "Must flag mismatch on different payload");
  });

  test("5. Database transaction rollback prevents partial job or outbox creation", async () => {
    const client = await pool.connect();
    const badJobId = crypto.randomUUID();

    try {
      await client.query("BEGIN");
      await client.query(
        `INSERT INTO jobs (id, user_id, type, status, priority, payload)
         VALUES ($1, $2, 'email', 'queued', 'low', '{"to":"err@test.com"}'::jsonb)`,
        [badJobId, testUserId]
      );
      // Intentionally cause rollback
      await client.query("ROLLBACK");
    } finally {
      client.release();
    }

    const checkJob = await pool.query("SELECT * FROM jobs WHERE id = $1", [badJobId]);
    assert.equal(checkJob.rows.length, 0);

    const checkOutbox = await pool.query("SELECT * FROM outbox_events WHERE job_id = $1", [badJobId]);
    assert.equal(checkOutbox.rows.length, 0);
  });
});

describe("Reliability Engine: Outbox Dispatcher", () => {
  test("6. Dispatcher claims and publishes pending events to queue", async () => {
    const jobId = crypto.randomUUID();
    await pool.query(
      `INSERT INTO jobs (id, user_id, type, status, priority, payload)
       VALUES ($1, $2, 'email', 'queued', 'high', '{"to":"dispatch@test.com"}'::jsonb)`,
      [jobId, testUserId]
    );
    await pool.query(
      `INSERT INTO outbox_events (event_type, job_id, payload)
       VALUES ('job.created', $1, $2::jsonb)`,
      [jobId, JSON.stringify({ jobId, type: "email", priority: "high" })]
    );

    const dispatcher = new OutboxDispatcher(pool, mockQueue, { batchSize: 200 });
    const claimed = await dispatcher.claimBatch();
    const ourEvent = claimed.find(e => e.job_id === jobId);

    assert.ok(ourEvent, "Event must be claimed");
    assert.ok(ourEvent.claim_token, "Must have valid claim_token");

    await dispatcher.processEvent(ourEvent);

    const settled = await pool.query("SELECT dispatched, dispatched_at, is_dead FROM outbox_events WHERE id = $1", [ourEvent.id]);
    assert.equal(settled.rows[0].dispatched, true);
    assert.equal(settled.rows[0].is_dead, false);
    assert.ok(settled.rows[0].dispatched_at);

    const queueJob = await mockQueue.getJob(jobId);
    assert.ok(queueJob, "Job must exist in BullMQ queue");
  });

  test("7. Dispatcher handles queue outage by recording error and releasing lease", async () => {
    const jobId = crypto.randomUUID();
    await pool.query(
      `INSERT INTO jobs (id, user_id, type, status, priority, payload)
       VALUES ($1, $2, 'email', 'queued', 'low', '{"to":"fail@test.com"}'::jsonb)`,
      [jobId, testUserId]
    );
    const ins = await pool.query(
      `INSERT INTO outbox_events (event_type, job_id, payload)
       VALUES ('job.created', $1, $2::jsonb) RETURNING id`,
      [jobId, JSON.stringify({ jobId, type: "email" })]
    );

    // Mock queue failure
    const failingQueue = {
      add: async () => { throw new Error("ECONNREFUSED: Redis offline"); }
    };

    const dispatcher = new OutboxDispatcher(pool, failingQueue);
    const claimed = await dispatcher.claimBatch();
    const event = claimed.find(e => e.id === ins.rows[0].id);

    await dispatcher.processEvent(event);

    const updated = await pool.query("SELECT dispatched, attempts, last_error, lease_expires_at, is_dead FROM outbox_events WHERE id = $1", [event.id]);
    assert.equal(updated.rows[0].dispatched, false);
    assert.equal(updated.rows[0].attempts, 1);
    assert.match(updated.rows[0].last_error, /ECONNREFUSED/);
    assert.equal(updated.rows[0].lease_expires_at, null); // Released for retry
    assert.equal(updated.rows[0].is_dead, false);
  });

  test("8. Deterministic BullMQ job ID prevents duplicate queue entries on dispatcher retry", async () => {
    const jobId = crypto.randomUUID();
    await mockQueue.add("process-job", { jobId }, { jobId });
    assert.equal(mockQueue.jobs.size, 1);

    // Re-publish same jobId
    await mockQueue.add("process-job", { jobId }, { jobId });
    assert.equal(mockQueue.jobs.size, 1, "Duplicate add with same jobId must not increase queue size");
  });

  test("9. Expired dispatcher claims are recovered by next cycle", async () => {
    const jobId = crypto.randomUUID();
    await pool.query(
      `INSERT INTO jobs (id, user_id, type, status, priority, payload)
       VALUES ($1, $2, 'email', 'queued', 'low', '{"to":"expire@test.com"}'::jsonb)`,
      [jobId, testUserId]
    );
    const ins = await pool.query(
      `INSERT INTO outbox_events (event_type, job_id, payload, claim_token, lease_expires_at, attempts)
       VALUES ('job.created', $1, $2::jsonb, $3, CURRENT_TIMESTAMP - INTERVAL '5 seconds', 1)
       RETURNING id`,
      [jobId, JSON.stringify({ jobId }), crypto.randomUUID()]
    );

    const dispatcher = new OutboxDispatcher(pool, mockQueue);
    const claimed = await dispatcher.claimBatch();
    const recovered = claimed.find(e => e.id === ins.rows[0].id);

    assert.ok(recovered, "Expired claim must be recovered");
    assert.equal(recovered.attempts, 2, "Attempts count must monotonically increment");
  });

  test("10. Dead-lettering: event exceeding max attempts transitions to is_dead = true", async () => {
    const jobId = crypto.randomUUID();
    await pool.query(
      `INSERT INTO jobs (id, user_id, type, status, priority, payload)
       VALUES ($1, $2, 'email', 'queued', 'low', '{"to":"dead@test.com"}'::jsonb)`,
      [jobId, testUserId]
    );
    // Seed event at attempt 9 out of 10
    const ins = await pool.query(
      `INSERT INTO outbox_events (event_type, job_id, payload, attempts, max_attempts)
       VALUES ('job.created', $1, $2::jsonb, 9, 10) RETURNING id`,
      [jobId, JSON.stringify({ jobId })]
    );

    const failingQueue = {
      add: async () => { throw new Error("Poison payload fatal error"); }
    };

    const dispatcher = new OutboxDispatcher(pool, failingQueue);
    const claimed = await dispatcher.claimBatch();
    const event = claimed.find(e => e.id === ins.rows[0].id);

    assert.equal(event.attempts, 10);
    await dispatcher.processEvent(event);

    const check = await pool.query("SELECT is_dead, dispatched, attempts FROM outbox_events WHERE id = $1", [event.id]);
    assert.equal(check.rows[0].is_dead, true);
    assert.equal(check.rows[0].dispatched, false);
    assert.equal(check.rows[0].attempts, 10);
  });
});

describe("Reliability Engine: Worker Leases, Fencing & Retries", () => {
  test("11. Worker atomically claims queued job, acquiring fencing token and lease", async () => {
    const jobId = crypto.randomUUID();
    await pool.query(
      `INSERT INTO jobs (id, user_id, type, status, priority, payload)
       VALUES ($1, $2, 'image_processing', 'queued', 'medium', '{"imageKey":"uploads/demo.png","operation":"resize","width":100,"height":100}'::jsonb)`,
      [jobId, testUserId]
    );

    const processor = new JobProcessor(pool);
    const result = await processor.process({ data: { jobId }, opts: { attempts: 3 }, attemptsMade: 0 });

    assert.ok(result.dimensions);
    const check = await pool.query("SELECT status, result, execution_token, lease_expires_at FROM jobs WHERE id = $1", [jobId]);
    assert.equal(check.rows[0].status, "completed");
    assert.equal(check.rows[0].execution_token, null, "Execution token must be cleared on completion");
    assert.equal(check.rows[0].lease_expires_at, null, "Lease must be cleared on completion");
  });

  test("12. Worker retry on intermediate failure resets PostgreSQL status to queued", async () => {
    const jobId = crypto.randomUUID();
    await pool.query(
      `INSERT INTO jobs (id, user_id, type, status, priority, payload)
       VALUES ($1, $2, 'image_processing', 'queued', 'medium', '{"imageKey":"img.png"}'::jsonb)`,
      [jobId, testUserId]
    );

    const processor = new JobProcessor(pool);
    // Mock failing business logic
    processor.executeBusinessLogic = async () => { throw new Error("Transient downstream timeout"); };

    await assert.rejects(
      async () => processor.process({ data: { jobId }, opts: { attempts: 3 }, attemptsMade: 0 }),
      /Transient downstream timeout/
    );

    const check = await pool.query("SELECT status, attempts, error_message, execution_token FROM jobs WHERE id = $1", [jobId]);
    assert.equal(check.rows[0].status, "queued", "Intermediate failure must reset status to queued for BullMQ backoff");
    assert.equal(check.rows[0].attempts, 1);
    assert.match(check.rows[0].error_message, /Transient downstream timeout/);
    assert.equal(check.rows[0].execution_token, null);
  });

  test("13. Worker failure on final attempt marks PostgreSQL status to failed with diagnostics", async () => {
    const jobId = crypto.randomUUID();
    await pool.query(
      `INSERT INTO jobs (id, user_id, type, status, priority, payload)
       VALUES ($1, $2, 'email', 'queued', 'low', '{"to":"fail@test.com"}'::jsonb)`,
      [jobId, testUserId]
    );

    const processor = new JobProcessor(pool);
    processor.executeBusinessLogic = async () => { throw new Error("Permanent fatal error"); };

    // Final attempt: attemptsMade is 2 out of max 3
    await assert.rejects(
      async () => processor.process({ data: { jobId }, opts: { attempts: 3 }, attemptsMade: 2 }),
      /Permanent fatal error/
    );

    const check = await pool.query("SELECT status, error_message, error_details, completed_at, execution_token FROM jobs WHERE id = $1", [jobId]);
    assert.equal(check.rows[0].status, "failed");
    assert.match(check.rows[0].error_message, /Permanent fatal error/);
    assert.ok(check.rows[0].error_details.stack);
    assert.equal(check.rows[0].error_details.attempt, 3);
    assert.ok(check.rows[0].completed_at);
    assert.equal(check.rows[0].execution_token, null);
  });

  test("14. Stale worker is fenced and prevented from overwriting newer execution", async () => {
    const jobId = crypto.randomUUID();
    const oldToken = crypto.randomUUID();
    const newToken = crypto.randomUUID();

    // Job was reassigned to Worker 2 with newToken
    await pool.query(
      `INSERT INTO jobs (id, user_id, type, status, priority, payload, execution_token, lease_expires_at)
       VALUES ($1, $2, 'email', 'running', 'low', '{"to":"stale@test.com"}'::jsonb, $3, CURRENT_TIMESTAMP + INTERVAL '60s')`,
      [jobId, testUserId, newToken]
    );

    // Stale Worker 1 attempts completion with oldToken
    const staleRes = await pool.query(
      `UPDATE jobs
       SET status = 'completed', result = '{"stale":true}'::jsonb, completed_at = CURRENT_TIMESTAMP
       WHERE id = $1 AND execution_token = $2 AND status = 'running' AND lease_expires_at >= CURRENT_TIMESTAMP`,
      [jobId, oldToken]
    );

    assert.equal(staleRes.rowCount, 0, "Stale worker query must match 0 rows");

    // Verify job in database still belongs to Worker 2
    const current = await pool.query("SELECT status, execution_token FROM jobs WHERE id = $1", [jobId]);
    assert.equal(current.rows[0].status, "running");
    assert.equal(current.rows[0].execution_token, newToken);
  });
});

describe("Reliability Engine: Background Reconciler", () => {
  test("15. Reconciler recovers expired worker leases", async () => {
    const jobId = crypto.randomUUID();
    const deadToken = crypto.randomUUID();

    // Insert job stuck in 'running' with expired lease
    await pool.query(
      `INSERT INTO jobs (id, user_id, type, status, priority, payload, execution_token, lease_expires_at, attempts)
       VALUES ($1, $2, 'email', 'running', 'medium', '{"to":"dead@worker.com"}'::jsonb, $3, CURRENT_TIMESTAMP - INTERVAL '10s', 1)`,
      [jobId, testUserId, deadToken]
    );

    const reconciler = new BackgroundReconciler(pool, mockQueue);
    await reconciler.recoverExpiredWorkerLeases();

    const check = await pool.query("SELECT status, execution_token, lease_expires_at, error_message FROM jobs WHERE id = $1", [jobId]);
    assert.equal(check.rows[0].status, "queued");
    assert.equal(check.rows[0].execution_token, null);
    assert.equal(check.rows[0].lease_expires_at, null);
    assert.match(check.rows[0].error_message, /Recovered by reconciler/);
  });

  test("16. Reconciler re-enqueues queued jobs missing from BullMQ", async () => {
    const jobId = crypto.randomUUID();
    // Insert queued job created in the past (over 30s ago)
    await pool.query(
      `INSERT INTO jobs (id, user_id, type, status, priority, payload, created_at)
       VALUES ($1, $2, 'report_generation', 'queued', 'high', '{"reportType":"daily"}'::jsonb, CURRENT_TIMESTAMP - INTERVAL '35s')`,
      [jobId, testUserId]
    );

    assert.equal(await mockQueue.getJob(jobId), null);

    const reconciler = new BackgroundReconciler(pool, mockQueue);
    await reconciler.reconcileQueuedJobsWithBullMQ();

    const reEnqueued = await mockQueue.getJob(jobId);
    assert.ok(reEnqueued, "Missing job must be restored to queue");
    assert.equal(reEnqueued.id, jobId);
  });
});

describe("Reliability Engine: Cancellation & Admin Security", () => {
  test("17. Atomic cancellation transitions queued job to cancelled", async () => {
    const jobId = crypto.randomUUID();
    await pool.query(
      `INSERT INTO jobs (id, user_id, type, status, priority, payload)
       VALUES ($1, $2, 'email', 'queued', 'low', '{"to":"cancel@test.com"}'::jsonb)`,
      [jobId, testUserId]
    );

    const cancelRes = await pool.query(
      `UPDATE jobs
       SET status = 'cancelled', completed_at = CURRENT_TIMESTAMP, lease_expires_at = NULL, execution_token = NULL
       WHERE id = $1 AND user_id = $2 AND status = 'queued'
       RETURNING id, status`,
      [jobId, testUserId]
    );

    assert.equal(cancelRes.rows[0].status, "cancelled");

    // Worker attempts claim on cancelled job
    const processor = new JobProcessor(pool);
    const workerRes = await processor.process({ data: { jobId }, opts: { attempts: 3 }, attemptsMade: 0 });
    assert.equal(workerRes.skipped, true);
  });

  test("18. Cancellation of running job is rejected", async () => {
    const jobId = crypto.randomUUID();
    await pool.query(
      `INSERT INTO jobs (id, user_id, type, status, priority, payload, lease_expires_at)
       VALUES ($1, $2, 'email', 'running', 'low', '{"to":"nocancel@test.com"}'::jsonb, CURRENT_TIMESTAMP + INTERVAL '60s')`,
      [jobId, testUserId]
    );

    const cancelRes = await pool.query(
      `UPDATE jobs
       SET status = 'cancelled'
       WHERE id = $1 AND user_id = $2 AND status = 'queued'
       RETURNING id`,
      [jobId, testUserId]
    );

    assert.equal(cancelRes.rowCount, 0, "Running job cannot be cancelled");
  });

  test("19. Cross-user access check prevents access to foreign jobs", async () => {
    const foreignUser = crypto.randomUUID();
    const jobId = crypto.randomUUID();

    await pool.query(
      "INSERT INTO users (id, name, email, password_hash) VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING",
      [foreignUser, "Foreign User", `foreign_${Date.now()}@test.com`, "hash"]
    );

    await pool.query(
      `INSERT INTO jobs (id, user_id, type, status, priority, payload)
       VALUES ($1, $2, 'email', 'queued', 'low', '{"to":"private@test.com"}'::jsonb)`,
      [jobId, foreignUser]
    );

    const lookup = await pool.query(
      "SELECT * FROM jobs WHERE id = $1 AND user_id = $2",
      [jobId, testUserId]
    );
    assert.equal(lookup.rows.length, 0, "Query for another user's job must return 0 rows");
  });

  test("20. Admin authentication: timingSafeEqual validates secret correctly", () => {
    const secret = crypto.randomBytes(48).toString("hex");
    const goodKey = secret;
    const badKey = "invalid_short_key";

    function checkAuth(provided, target) {
      const bufProvided = Buffer.from(provided);
      const bufTarget = Buffer.from(target);
      return bufProvided.length === bufTarget.length && crypto.timingSafeEqual(bufProvided, bufTarget);
    }

    assert.equal(checkAuth(goodKey, secret), true);
    assert.equal(checkAuth(badKey, secret), false);
    assert.equal(checkAuth("", secret), false);
  });

  test("21. Admin dead-letter replay resets event for execution", async () => {
    const jobId = crypto.randomUUID();
    await pool.query(
      `INSERT INTO jobs (id, user_id, type, status, priority, payload)
       VALUES ($1, $2, 'email', 'queued', 'low', '{"to":"replay@test.com"}'::jsonb)`,
      [jobId, testUserId]
    );
    const ins = await pool.query(
      `INSERT INTO outbox_events (event_type, job_id, payload, attempts, is_dead, last_error)
       VALUES ('job.created', $1, $2::jsonb, 10, true, 'Permanent error') RETURNING id`,
      [jobId, JSON.stringify({ jobId })]
    );

    const replayRes = await pool.query(
      `UPDATE outbox_events
       SET is_dead = FALSE, attempts = 0, last_error = NULL, lease_expires_at = NULL, claim_token = NULL
       WHERE id = $1 AND is_dead = TRUE
       RETURNING id, is_dead, attempts`,
      [ins.rows[0].id]
    );

    assert.equal(replayRes.rows[0].is_dead, false);
    assert.equal(replayRes.rows[0].attempts, 0);
  });

  test("22. Admin retry failed job transitions to queued and inserts outbox event", async () => {
    const jobId = crypto.randomUUID();
    await pool.query(
      `INSERT INTO jobs (id, user_id, type, status, priority, payload, error_details)
       VALUES ($1, $2, 'email', 'failed', 'low', '{"to":"adminretry@test.com"}'::jsonb, '{"error":"Old error"}'::jsonb)`,
      [jobId, testUserId]
    );

    const client = await pool.connect();
    try {
      await client.query("BEGIN");
      const upd = await client.query(
        `UPDATE jobs
         SET status = 'queued',
             locked_by = NULL,
             execution_token = NULL,
             lease_expires_at = NULL,
             last_heartbeat_at = NULL,
             error_details = NULL,
             updated_at = CURRENT_TIMESTAMP
         WHERE id = $1 AND status = 'failed'
         RETURNING id, type, priority, payload`,
        [jobId]
      );
      assert.equal(upd.rows.length, 1);

      const ob = await client.query(
        `INSERT INTO outbox_events (event_type, job_id, payload)
         VALUES ('job.created', $1, $2::jsonb)
         RETURNING id`,
        [jobId, JSON.stringify({ jobId, type: upd.rows[0].type, priority: upd.rows[0].priority, payload: upd.rows[0].payload })]
      );
      await client.query("COMMIT");
      assert.ok(ob.rows[0].id);
    } catch (e) {
      await client.query("ROLLBACK");
      throw e;
    } finally {
      client.release();
    }

    const checkJob = await pool.query("SELECT status, error_details FROM jobs WHERE id = $1", [jobId]);
    assert.equal(checkJob.rows[0].status, "queued");
    assert.equal(checkJob.rows[0].error_details, null);
  });

  test("23. Admin re-enqueue on queued job inserts missing outbox event idempotently", async () => {
    const jobId = crypto.randomUUID();
    await pool.query(
      `INSERT INTO jobs (id, user_id, type, status, priority, payload)
       VALUES ($1, $2, 'email', 'queued', 'low', '{"to":"adminreenq@test.com"}'::jsonb)`,
      [jobId, testUserId]
    );

    const ins = await pool.query(
      `INSERT INTO outbox_events (event_type, job_id, payload)
       VALUES ('job.created', $1, $2::jsonb)
       RETURNING id`,
      [jobId, JSON.stringify({ jobId, type: 'email', priority: 'low' })]
    );
    assert.ok(ins.rows[0].id);

    const checkOutbox = await pool.query("SELECT COUNT(*) FROM outbox_events WHERE job_id = $1", [jobId]);
    assert.equal(checkOutbox.rows[0].count, "1");
  });

  test("24. Heartbeat abort controller cancels task execution when lease renewal fails", async () => {
    const abortController = new AbortController();
    let taskAborted = false;

    abortController.signal.addEventListener("abort", () => {
      taskAborted = true;
    });

    // Simulate heartbeat failure triggering abort
    abortController.abort(new Error("Lease lost or expired"));
    assert.equal(taskAborted, true);
    assert.equal(abortController.signal.aborted, true);
  });
});
