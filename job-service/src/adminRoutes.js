const asyncHandler = require("./asyncHandler");
const enqueueJob = require("./enqueueJob");
const express = require("express");
const crypto = require("crypto");

const router = express.Router();

function requireAdmin(req, res, next) {
  const secret = process.env.ADMIN_API_KEY;
  if (!secret || secret.length < 32 || secret.startsWith("admin_secret_key_taskflow_")) {
    return res.status(500).json({
      error: "ADMIN_API_KEY is not configured securely (must be at least 32 characters)",
      requestId: req.requestId
    });
  }

  const provided = req.get("x-admin-key") || "";
  const bufProvided = Buffer.from(provided);
  const bufSecret = Buffer.from(secret);

  const isValid =
    bufProvided.length === bufSecret.length &&
    crypto.timingSafeEqual(bufProvided, bufSecret);

  if (!isValid) {
    return res.status(401).json({
      error: "Unauthorized administrative access: invalid or missing x-admin-key header",
      requestId: req.requestId
    });
  }

  next();
}

router.use(requireAdmin);

// 1. Live health probe checking actual database and Redis responsiveness
router.get("/reliability/health", asyncHandler(async (req, res) => {
  const { pool, jobQueue } = req.app.locals;
  let dbOk = false;
  let redisOk = false;
  let dbLatencyMs = null;
  let redisLatencyMs = null;

  try {
    const t0 = Date.now();
    await pool.query("SELECT 1");
    dbLatencyMs = Date.now() - t0;
    dbOk = true;
  } catch (_e) {
    dbOk = false;
  }

  try {
    const t0 = Date.now();
    const client = await jobQueue.client;
    await client.ping();
    redisLatencyMs = Date.now() - t0;
    redisOk = true;
  } catch (_e) {
    redisOk = false;
  }

  const [outboxStats, expiredStats] = await Promise.all([
    pool.query(`
      SELECT
        COUNT(*) FILTER (WHERE dispatched = FALSE AND is_dead = FALSE)::int AS pending_outbox,
        COUNT(*) FILTER (WHERE is_dead = TRUE)::int AS dead_outbox,
        COUNT(*) FILTER (WHERE dispatched = TRUE)::int AS dispatched_outbox
      FROM outbox_events
    `).catch(() => ({ rows: [{ pending_outbox: -1, dead_outbox: -1, dispatched_outbox: -1 }] })),
    pool.query(`
      SELECT COUNT(*)::int AS expired_leases
      FROM jobs
      WHERE status = 'running' AND lease_expires_at < CURRENT_TIMESTAMP
    `).catch(() => ({ rows: [{ expired_leases: -1 }] }))
  ]);

  const healthy = dbOk && redisOk;
  res.status(healthy ? 200 : 503).json({
    status: healthy ? "healthy" : "degraded",
    components: {
      postgres: { status: dbOk ? "up" : "down", latencyMs: dbLatencyMs },
      redis: { status: redisOk ? "up" : "down", latencyMs: redisLatencyMs }
    },
    outbox: outboxStats.rows[0],
    leases: expiredStats.rows[0],
    timestamp: new Date().toISOString()
  });
}));

// 2. View dead-lettered outbox events
router.get("/outbox/dead", asyncHandler(async (req, res) => {
  const { pool } = req.app.locals;
  const { rows } = await pool.query(
    `SELECT id, event_type, job_id, payload, created_at, attempts, max_attempts, last_error
     FROM outbox_events
     WHERE is_dead = TRUE
     ORDER BY created_at DESC
     LIMIT 100`
  );
  res.json({ deadEvents: rows, count: rows.length });
}));

// 3. Replay a dead-lettered outbox event
router.post("/outbox/:id/replay", asyncHandler(async (req, res) => {
  const { pool } = req.app.locals;
  const updated = await pool.query(
    `UPDATE outbox_events
     SET is_dead = FALSE,
         attempts = 0,
         last_error = NULL,
         lease_expires_at = NULL,
         claim_token = NULL,
         claimed_by = NULL
     WHERE id = $1 AND is_dead = TRUE
     RETURNING id, job_id, attempts, is_dead`,
    [req.params.id]
  );
  if (!updated.rows[0]) {
    return res.status(404).json({ error: "Dead outbox event not found" });
  }
  res.json({ message: "Outbox event queued for replay", event: updated.rows[0] });
}));

// 4. View failed jobs with error details
router.get("/jobs/failed", asyncHandler(async (req, res) => {
  const { pool } = req.app.locals;
  const { rows } = await pool.query(
    `SELECT id, user_id, type, priority, attempts, error_message, error_details, created_at, completed_at
     FROM jobs
     WHERE status = 'failed'
     ORDER BY completed_at DESC NULLS LAST
     LIMIT 100`
  );
  res.json({ failedJobs: rows, count: rows.length });
}));

// 5. Retry an exhausted failed job
router.post("/jobs/:id/retry", asyncHandler(async (req, res) => {
  const { pool, jobQueue } = req.app.locals;
  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    const { rows } = await client.query(
      `UPDATE jobs
       SET status = 'queued',
           attempts = 0,
           error_message = NULL,
           error_details = NULL,
           completed_at = NULL,
           started_at = NULL,
           locked_by = NULL,
           execution_token = NULL,
           lease_expires_at = NULL
       WHERE id = $1 AND status = 'failed'
       RETURNING id, user_id, type, priority, payload`,
      [req.params.id]
    );

    if (!rows[0]) {
      await client.query("ROLLBACK");
      return res.status(404).json({ error: "Job not found or not in failed status" });
    }

    const job = rows[0];

    // Remove any stale BullMQ job if present
    const existing = await jobQueue.getJob(job.id);
    if (existing) {
      await existing.remove().catch(() => {});
    }

    // Add to outbox for reliable dispatch
    await client.query(
      `INSERT INTO outbox_events (event_type, job_id, payload)
       VALUES ('job.retry', $1, $2::jsonb)`,
      [job.id, JSON.stringify({ jobId: job.id, type: job.type, priority: job.priority, attempts: 3 })]
    );

    await client.query("COMMIT");
    res.json({ message: "Job reset to queued and outbox event created for retry", job: rows[0] });
  } catch (err) {
    await client.query("ROLLBACK").catch(() => {});
    res.status(500).json({ error: "Failed to retry job", message: err.message });
  } finally {
    client.release();
  }
}));

// 6. Manually re-enqueue a queued job into BullMQ
router.post("/jobs/:id/re-enqueue", asyncHandler(async (req, res) => {
  const { pool, jobQueue } = req.app.locals;
  const { rows } = await pool.query(
    "SELECT id, priority, status FROM jobs WHERE id = $1",
    [req.params.id]
  );
  if (!rows[0]) return res.status(404).json({ error: "Job not found" });
  const job = rows[0];
  if (job.status !== "queued") {
    return res.status(409).json({
      error: `Cannot re-enqueue job with status '${job.status}'. Only 'queued' jobs can be enqueued.`
    });
  }

  const existingBullJob = await jobQueue.getJob(job.id);
  if (existingBullJob) {
    await existingBullJob.remove().catch(() => {});
  }

  await enqueueJob(jobQueue, { jobId: job.id, priority: job.priority });

  res.json({ message: "Job manually enqueued in BullMQ", jobId: job.id });
}));

module.exports = router;
