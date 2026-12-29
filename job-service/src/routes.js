const asyncHandler = require("./asyncHandler");
const express = require("express");
const bcrypt = require("bcryptjs");
const rateLimit = require("express-rate-limit");
const { z } = require("zod");
const pool = require("./db");
const { connection, jobQueue } = require("./queue");
const { signToken, requireAuth } = require("./auth");
const { validateCreateJob, registerSchema, loginSchema } = require("./validation");
const { computeFingerprint } = require("./canonicalJson");

const storage = require("../../shared/storage");
const router = express.Router();
const uuidSchema = z.string().uuid();

// Strict brute-force protection on authentication endpoints
const authLimiter = rateLimit({
  windowMs: 15 * 60 * 1000, // 15 minutes
  max: 30, // 30 attempts per 15 min per IP
  standardHeaders: true,
  legacyHeaders: false,
  message: { error: "Too many authentication requests, please try again in 15 minutes." }
});

function validationError(res, issues, requestId) {
  return res.status(400).json({
    error: "Validation failed",
    details: issues.map((issue) => ({ path: issue.path.join("."), message: issue.message })),
    requestId
  });
}

async function publishEvent(event, data) {
  try {
    const payload = JSON.stringify({ event, timestamp: new Date().toISOString(), ...data });
    await connection.publish("taskflow:job-events", payload);
  } catch (_e) {}
}

router.get("/health", asyncHandler(async (_req, res) => {
  await pool.query("SELECT 1");
  res.json({ status: "ok", service: "job-service", database: "ok" });
}));

// Real-time Server-Sent Events (SSE) Stream
router.get("/jobs/stream", requireAuth, (req, res) => {
  const user = req.user;
  res.setHeader("Content-Type", "text/event-stream");
  res.setHeader("Cache-Control", "no-cache, no-transform");
  res.setHeader("Connection", "keep-alive");
  res.setHeader("X-Accel-Buffering", "no");
  res.flushHeaders?.();

  res.write(`data: ${JSON.stringify({ event: "connected", userId: user.id })}\n\n`);

  const sub = connection.duplicate();
  sub.subscribe("taskflow:job-events", () => {});

  const onMessage = (channel, msg) => {
    if (channel === "taskflow:job-events") {
      try {
        const parsed = JSON.parse(msg);
        if (parsed.userId === user.id) {
          res.write(`data: ${msg}\n\n`);
        }
      } catch (_) {}
    }
  };

  sub.on("message", onMessage);

  const keepAliveTimer = setInterval(() => {
    res.write(": keepalive\n\n");
  }, 15000);

  const reconnectTimer = setTimeout(() => res.end(), 60000);
  res.on("close", () => {
    clearTimeout(reconnectTimer);
    clearInterval(keepAliveTimer);
    sub.removeListener("message", onMessage);
    sub.unsubscribe("taskflow:job-events").catch(() => {});
    sub.quit().catch(() => {});
  });
});

router.post("/auth/register", authLimiter, asyncHandler(async (req, res) => {
  const parsed = registerSchema.safeParse(req.body);
  if (!parsed.success) return validationError(res, parsed.error.issues, req.requestId);

  const { name, email, password } = parsed.data;
  const passwordHash = await bcrypt.hash(password, 12);
  try {
    const result = await pool.query(
      "INSERT INTO users (name, email, password_hash) VALUES ($1, $2, $3) RETURNING id, name, email, created_at",
      [name, email, passwordHash]
    );
    const user = result.rows[0];
    res.status(201).json({ user, token: signToken(user) });
  } catch (error) {
    if (error.code === "23505") return res.status(409).json({ error: "An account with this email already exists", requestId: req.requestId });
    throw error;
  }
}));

router.post("/auth/login", authLimiter, asyncHandler(async (req, res) => {
  const parsed = loginSchema.safeParse(req.body);
  if (!parsed.success) return validationError(res, parsed.error.issues, req.requestId);

  const { email, password } = parsed.data;
  const result = await pool.query(
    "SELECT id, name, email, password_hash, created_at FROM users WHERE email = $1",
    [email]
  );
  const user = result.rows[0];
  if (!user || !(await bcrypt.compare(password, user.password_hash))) {
    return res.status(401).json({ error: "Invalid email or password", requestId: req.requestId });
  }
  delete user.password_hash;
  res.json({ user, token: signToken(user) });
}));

router.get("/auth/me", requireAuth, asyncHandler(async (req, res) => {
  const result = await pool.query(
    "SELECT id, name, email, created_at FROM users WHERE id = $1",
    [req.user.id]
  );
  if (!result.rows[0]) return res.status(401).json({ error: "Account no longer exists", requestId: req.requestId });
  res.json({ user: result.rows[0] });
}));

router.post("/jobs", requireAuth, asyncHandler(async (req, res) => {
  const parsed = validateCreateJob(req.body);
  if (!parsed.success) return validationError(res, parsed.issues, req.requestId);
  const { type, priority, payload } = parsed.data;
  if (type === "image_processing" && payload.imageKey !== "uploads/demo.png" &&
      !storage.isOwnedUpload(payload.imageKey, req.user.id)) {
    return res.status(404).json({ error: "Image upload not found", requestId: req.requestId });
  }
  if (type === "email" && process.env.NODE_ENV === "production") {
    const recipients = (process.env.SMTP_ALLOWED_RECIPIENTS || "").toLowerCase().split(",").map(value => value.trim());
    if (!recipients.includes(payload.to.toLowerCase())) {
      return res.status(403).json({ error: "Email recipient is not enabled for delivery", requestId: req.requestId });
    }
  }

  const idempotencyKey = req.get("idempotency-key") || null;
  const fingerprint = computeFingerprint(type, priority, payload);

  // 1. Check existing record if idempotency key was supplied
  if (idempotencyKey) {
    const existing = await pool.query(
      `SELECT id, user_id, type, status, priority, payload, result, error_message,
              attempts, created_at, updated_at, started_at, completed_at, payload_fingerprint
       FROM jobs
       WHERE user_id = $1 AND idempotency_key = $2`,
      [req.user.id, idempotencyKey]
    );

    if (existing.rows.length > 0) {
      const match = existing.rows[0];
      if (match.payload_fingerprint !== fingerprint) {
        return res.status(409).json({
          error: "Idempotency key reused with different request payload",
          code: "IDEMPOTENCY_PAYLOAD_MISMATCH",
          requestId: req.requestId
        });
      }
      res.setHeader("Idempotency-Replay", "true");
      return res.status(200).json({ job: match });
    }
  }

  // 2. Transactional Insertion: Job + Outbox Event
  const client = await pool.connect();
  try {
    await client.query("BEGIN");

    const inserted = await client.query(
      `INSERT INTO jobs (user_id, type, status, priority, payload, idempotency_key, payload_fingerprint)
       VALUES ($1, $2, 'queued', $3, $4::jsonb, $5, $6)
       RETURNING id, user_id, type, status, priority, payload, result, error_message,
                 attempts, created_at, updated_at, started_at, completed_at`,
      [req.user.id, type, priority, JSON.stringify(payload), idempotencyKey, fingerprint]
    );
    const job = inserted.rows[0];

    await client.query(
      `INSERT INTO outbox_events (event_type, job_id, payload)
       VALUES ('job.created', $1, $2::jsonb)`,
      [job.id, JSON.stringify({ jobId: job.id, type, priority, attempts: 3 })]
    );

    await client.query("COMMIT");
    publishEvent("job_created", { jobId: job.id, status: "queued", userId: req.user.id, job });
    res.status(201).json({ job });
  } catch (error) {
    await client.query("ROLLBACK").catch(() => {});

    // Handle concurrent insertion race condition on identical idempotency key
    if (error.code === "23505" && error.constraint === "idx_jobs_user_idempotency") {
      const raceWinner = await pool.query(
        `SELECT id, user_id, type, status, priority, payload, result, error_message,
                attempts, created_at, updated_at, started_at, completed_at, payload_fingerprint
         FROM jobs
         WHERE user_id = $1 AND idempotency_key = $2`,
        [req.user.id, idempotencyKey]
      );
      if (raceWinner.rows.length > 0) {
        const match = raceWinner.rows[0];
        if (match.payload_fingerprint !== fingerprint) {
          return res.status(409).json({
            error: "Idempotency key reused with different request payload",
            code: "IDEMPOTENCY_PAYLOAD_MISMATCH",
            requestId: req.requestId
          });
        }
        res.setHeader("Idempotency-Replay", "true");
        return res.status(200).json({ job: match });
      }
    }
    throw error;
  } finally {
    client.release();
  }
}));

router.get("/jobs/stats", requireAuth, asyncHandler(async (req, res) => {
  const result = await pool.query(
    "SELECT status, COUNT(*)::int AS count FROM jobs WHERE user_id = $1 GROUP BY status",
    [req.user.id]
  );
  const stats = { queued: 0, running: 0, completed: 0, failed: 0, cancelled: 0 };
  for (const row of result.rows) stats[row.status] = row.count;
  res.json({ stats });
}));

router.get("/jobs", requireAuth, asyncHandler(async (req, res) => {
  const page = Math.max(1, Math.min(100000, Number.parseInt(req.query.page, 10) || 1));
  const limit = Math.max(1, Math.min(100, Number.parseInt(req.query.limit, 10) || 20));
  const status = req.query.status || null;
  const allowedStatuses = ["queued", "running", "completed", "failed", "cancelled"];
  if (status && !allowedStatuses.includes(status)) {
    return res.status(400).json({ error: "Invalid status filter", requestId: req.requestId });
  }
  const countResult = await pool.query(
    "SELECT COUNT(*)::int AS total FROM jobs WHERE user_id = $1 AND ($2::text IS NULL OR status = $2)",
    [req.user.id, status]
  );
  const result = await pool.query(
    `SELECT id, type, status, priority, payload, result, error_message, attempts,
            created_at, updated_at, started_at, completed_at
     FROM jobs
     WHERE user_id = $1 AND ($2::text IS NULL OR status = $2)
     ORDER BY created_at DESC
     LIMIT $3 OFFSET $4`,
    [req.user.id, status, limit, (page - 1) * limit]
  );
  res.json({ items: result.rows, total: countResult.rows[0].total, page, limit });
}));

router.get("/jobs/:id", requireAuth, asyncHandler(async (req, res) => {
  const idResult = uuidSchema.safeParse(req.params.id);
  if (!idResult.success) return res.status(400).json({ error: "Job ID must be a valid UUID", requestId: req.requestId });

  const result = await pool.query(
    `SELECT id, type, status, priority, payload, result, error_message, attempts,
            created_at, updated_at, started_at, completed_at
     FROM jobs WHERE id = $1 AND user_id = $2`,
    [idResult.data, req.user.id]
  );
  if (!result.rows[0]) return res.status(404).json({ error: "Job not found", requestId: req.requestId });
  res.json({ job: result.rows[0] });
}));

router.patch("/jobs/:id/cancel", requireAuth, asyncHandler(async (req, res) => {
  const idResult = uuidSchema.safeParse(req.params.id);
  if (!idResult.success) return res.status(400).json({ error: "Job ID must be a valid UUID", requestId: req.requestId });

  // 1. Atomic state transition in PostgreSQL (The Authority)
  const updated = await pool.query(
    `UPDATE jobs
     SET status = 'cancelled',
         completed_at = CURRENT_TIMESTAMP,
         lease_expires_at = NULL,
         locked_by = NULL,
         execution_token = NULL
     WHERE id = $1 AND user_id = $2 AND status = 'queued'
     RETURNING id, type, status, priority, payload, created_at, updated_at`,
    [idResult.data, req.user.id]
  );

  if (!updated.rows[0]) {
    const found = await pool.query(
      "SELECT id, status FROM jobs WHERE id = $1 AND user_id = $2",
      [idResult.data, req.user.id]
    );
    if (!found.rows[0]) {
      return res.status(404).json({ error: "Job not found", requestId: req.requestId });
    }
    return res.status(409).json({
      error: "Only queued jobs can be cancelled",
      currentStatus: found.rows[0].status,
      requestId: req.requestId
    });
  }

  // 2. Best-effort BullMQ removal.
  // Even if this throws or BullMQ is unreachable, PostgreSQL status 'cancelled'
  // prevents any worker from claiming or executing the job.
  try {
    const queued = await jobQueue.getJob(idResult.data);
    if (queued) {
      await queued.remove();
    }
  } catch (err) {
    console.warn(JSON.stringify({
      level: "warn",
      service: "job-service",
      requestId: req.requestId,
      message: "BullMQ queue eviction skipped during cancellation",
      jobId: idResult.data,
      error: err.message
    }));
  }

  publishEvent("job_cancelled", { jobId: updated.rows[0].id, status: "cancelled", userId: req.user.id });
  res.json({ job: updated.rows[0] });
}));

module.exports = router;
