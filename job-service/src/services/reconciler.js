const enqueueJob = require("../enqueueJob");
class BackgroundReconciler {
  constructor(pool, jobQueue, options = {}) {
    this.pool = pool;
    this.jobQueue = jobQueue;
    this.intervalMs = options.intervalMs || 30000;
    this.maxWorkerAttempts = options.maxWorkerAttempts || 3;
    this.timer = null;
    this.isRunning = false;
    this.isProcessing = false;
  }

  start() {
    if (this.isRunning) return;
    this.isRunning = true;
    this.scheduleNext();
    console.log(JSON.stringify({
      level: "info",
      service: "reconciler",
      message: "Background reconciler started",
      intervalMs: this.intervalMs
    }));
  }

  scheduleNext() {
    if (!this.isRunning) return;
    this.timer = setTimeout(async () => {
      try {
        await this.runCycle();
      } catch (err) {
        console.error(JSON.stringify({
          level: "error",
          service: "reconciler",
          message: "Reconciler cycle error",
          error: err.message
        }));
      } finally {
        this.scheduleNext();
      }
    }, this.intervalMs);
  }

  async runCycle() {
    if (this.isProcessing) return;
    this.isProcessing = true;

    try {
      await this.recoverExpiredWorkerLeases();
      await this.reconcileQueuedJobsWithBullMQ();
    } finally {
      this.isProcessing = false;
    }
  }

  async recoverExpiredWorkerLeases() {
    const { rows: expiredCandidates } = await this.pool.query(
      `SELECT id, execution_token, attempts
       FROM jobs
       WHERE status = 'running'
         AND lease_expires_at < CURRENT_TIMESTAMP
       LIMIT 50`
    );

    for (const job of expiredCandidates) {
      if (job.attempts < this.maxWorkerAttempts) {
        // Atomic reset to queued: Token and expired lease MUST still match
        const res = await this.pool.query(
          `UPDATE jobs
           SET status = 'queued',
               execution_token = NULL,
               locked_by = NULL,
               lease_expires_at = NULL,
               error_message = 'Recovered by reconciler after worker lease expiration'
           WHERE id = $1
             AND execution_token = $2
             AND status = 'running'
             AND lease_expires_at < CURRENT_TIMESTAMP`,
          [job.id, job.execution_token]
        );
        if (res.rowCount > 0) {
          console.log(JSON.stringify({
            level: "warn",
            service: "reconciler",
            event: "lease_recovered",
            jobId: job.id,
            action: "reset_to_queued"
          }));
        }
      } else {
        // Exhausted attempts: Atomic transition to failed
        const res = await this.pool.query(
          `UPDATE jobs
           SET status = 'failed',
               completed_at = CURRENT_TIMESTAMP,
               lease_expires_at = NULL,
               execution_token = NULL,
               locked_by = NULL,
               error_message = 'Job failed: worker lease expired and maximum attempts exhausted'
           WHERE id = $1
             AND execution_token = $2
             AND status = 'running'
             AND lease_expires_at < CURRENT_TIMESTAMP`,
          [job.id, job.execution_token]
        );
        if (res.rowCount > 0) {
          console.log(JSON.stringify({
            level: "warn",
            service: "reconciler",
            event: "lease_expired_exhausted",
            jobId: job.id,
            action: "marked_failed"
          }));
        }
      }
    }
  }

  async reconcileQueuedJobsWithBullMQ() {
    const client = await this.pool.connect();
    try {
      const { rows: queuedJobs } = await client.query(
        `SELECT id, priority
         FROM jobs
         WHERE status = 'queued'
           AND created_at < CURRENT_TIMESTAMP - INTERVAL '30 seconds'
         ORDER BY created_at DESC
         LIMIT 100`
      );

      for (const job of queuedJobs) {
        await client.query("BEGIN");
        // Acquire non-blocking transaction-level advisory lock for this specific job
        const lockRes = await client.query(
          "SELECT pg_try_advisory_xact_lock(hashtext('reconcile:' || $1::text)) AS acquired",
          [job.id]
        );

        if (!lockRes.rows[0].acquired) {
          await client.query("ROLLBACK");
          continue; // Currently being handled by a peer reconciler
        }

        try {
          const bullJob = await this.jobQueue.getJob(job.id);
          if (!bullJob) {
            console.warn(JSON.stringify({
              level: "warn",
              service: "reconciler",
              event: "missing_queue_entry",
              jobId: job.id,
              action: "re_enqueued"
            }));
            await enqueueJob(this.jobQueue, { jobId: job.id, priority: job.priority });
          } else {
            const state = await bullJob.getState();
            if (state === "completed" || state === "failed") {
              console.warn(JSON.stringify({
                level: "warn",
                service: "reconciler",
                event: "stale_queue_state",
                jobId: job.id,
                bullMQState: state,
                action: "evicted_and_re_enqueued"
              }));
              await bullJob.remove().catch(() => {});
              await enqueueJob(this.jobQueue, { jobId: job.id, priority: job.priority });
            }
            // If state is waiting, delayed, prioritized, or active -> leave untouched
          }
          await client.query("COMMIT");
        } catch (jobErr) {
          await client.query("ROLLBACK").catch(() => {});
          console.error(JSON.stringify({
            level: "error",
            service: "reconciler",
            message: "Error reconciling job",
            jobId: job.id,
            error: jobErr.message
          }));
        }
      }
    } finally {
      client.release();
    }
  }

  async stop() {
    this.isRunning = false;
    if (this.timer) {
      clearTimeout(this.timer);
      this.timer = null;
    }
    let waitCycles = 0;
    while (this.isProcessing && waitCycles < 20) {
      await new Promise(resolve => setTimeout(resolve, 200));
      waitCycles++;
    }
    console.log(JSON.stringify({
      level: "info",
      service: "reconciler",
      message: "Background reconciler stopped"
    }));
  }
}

module.exports = BackgroundReconciler;
