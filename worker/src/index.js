require("dotenv").config({ path: require("path").resolve(__dirname, "../../.env") });
const { Worker } = require("bullmq");
const IORedis = require("ioredis");
const { Pool } = require("pg");
const JobProcessor = require("./processor");

const connection = new IORedis(process.env.REDIS_URL || "redis://localhost:6379", {
  maxRetriesPerRequest: null
});

const pool = new Pool({
  host: process.env.DB_HOST || "localhost",
  port: Number(process.env.DB_PORT || 5432),
  database: process.env.DB_NAME || "job_platform",
  user: process.env.DB_USER || "job_app",
  password: process.env.DB_PASSWORD,
  max: Number(process.env.DB_POOL_MAX || 10),
  connectionTimeoutMillis: 5000
});

const processor = new JobProcessor(pool, {
  leaseDurationSeconds: Number(process.env.WORKER_LEASE_SECONDS || 60),
  heartbeatIntervalMs: Number(process.env.WORKER_HEARTBEAT_INTERVAL_MS || 20000),
  publisher: connection
});

const worker = new Worker(
  "background-jobs",
  async (queueJob) => processor.process(queueJob),
  {
    connection,
    concurrency: Number(process.env.WORKER_CONCURRENCY || 5),
    lockDuration: 30000,
    stalledInterval: 30000,
    maxStalledCount: 2
  }
);

// Secondary safety net for unhandled rejections or stall exhaustion in BullMQ
worker.on("failed", async (job, error) => {
  if (!job) return;
  console.error(JSON.stringify({
    level: "error",
    service: "worker",
    jobId: job.data?.jobId,
    attemptsMade: job.attemptsMade,
    message: error.message
  }));

  if (job.attemptsMade >= (job.opts.attempts || 1)) {
    try {
      const errorDetails = {
        message: error.message,
        stack: error.stack ? error.stack.slice(0, 1500) : null,
        failedAt: new Date().toISOString(),
        attemptsMade: job.attemptsMade,
        source: "bullmq_failure_hook"
      };

      await pool.query(
        `UPDATE jobs
         SET status = 'failed',
             error_message = $2,
             error_details = $3::jsonb,
             completed_at = CURRENT_TIMESTAMP,
             lease_expires_at = NULL,
             execution_token = NULL,
             locked_by = NULL
         WHERE id = $1 AND status NOT IN ('completed', 'cancelled')`,
        [job.data.jobId, String(error.message).slice(0, 2000), JSON.stringify(errorDetails)]
      );
    } catch (dbError) {
      console.error("Could not persist final job failure in worker hook:", dbError.message);
    }
  }
});

worker.on("stalled", (jobId) => {
  console.warn(JSON.stringify({
    level: "warn",
    service: "worker",
    jobId,
    message: "BullMQ detected stalled lock for job. Re-queuing or failing according to stall policy."
  }));
});

worker.on("error", (error) => console.error("Worker process error:", error.message));
console.log(`Background worker listening on queue background-jobs (workerId: ${processor.workerId})`);

let isShuttingDown = false;
async function shutdown() {
  if (isShuttingDown) return;
  isShuttingDown = true;
  console.log(JSON.stringify({ level: "info", service: "worker", message: "Worker graceful shutdown initiated" }));

  // Hard timeout fallback: 25 seconds
  const timer = setTimeout(() => {
    console.error("Worker shutdown timed out, forcing exit.");
    process.exit(1);
  }, 25000);
  timer.unref();

  await worker.close().catch(() => {});
  await connection.quit().catch(() => {});
  await pool.end().catch(() => {});

  console.log(JSON.stringify({ level: "info", service: "worker", message: "Worker shutdown complete" }));
  process.exit(0);
}

process.on("SIGTERM", shutdown);
process.on("SIGINT", shutdown);
