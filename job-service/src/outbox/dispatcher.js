const enqueueJob = require("../enqueueJob");
const crypto = require("crypto");

class OutboxDispatcher {
  constructor(pool, jobQueue, options = {}) {
    this.pool = pool;
    this.jobQueue = jobQueue;
    this.instanceId = `${process.env.HOSTNAME || "job-service"}:${process.pid}:${crypto.randomUUID().slice(0, 8)}`;
    this.pollIntervalMs = options.pollIntervalMs || 1000;
    this.batchSize = options.batchSize || 25;
    this.leaseDurationSeconds = options.leaseDurationSeconds || 30;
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
      service: "outbox-dispatcher",
      message: "Outbox dispatcher started",
      instanceId: this.instanceId,
      pollIntervalMs: this.pollIntervalMs,
      batchSize: this.batchSize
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
          service: "outbox-dispatcher",
          message: "Outbox cycle error",
          error: err.message
        }));
      } finally {
        this.scheduleNext();
      }
    }, this.pollIntervalMs);
  }

  async runCycle() {
    if (this.isProcessing) return;
    this.isProcessing = true;

    try {
      const claimedEvents = await this.claimBatch();
      if (!claimedEvents.length) return;

      for (const event of claimedEvents) {
        await this.processEvent(event);
      }
    } finally {
      this.isProcessing = false;
    }
  }

  async claimBatch() {
    const claimToken = crypto.randomUUID();
    const client = await this.pool.connect();
    try {
      await client.query("BEGIN");

      // 1. Housekeeping: Dead-letter any abandoned/crashed claims that exhausted attempts
      await client.query(
        `UPDATE outbox_events
         SET is_dead = TRUE,
             lease_expires_at = NULL,
             last_error = COALESCE(last_error, 'Abandoned claim expired after exhausting max attempts')
         WHERE dispatched = FALSE
           AND is_dead = FALSE
           AND attempts >= max_attempts
           AND lease_expires_at < CURRENT_TIMESTAMP`
      );

      // 2. Claim pending events strictly below max_attempts using atomic CTE
      const { rows } = await client.query(
        `WITH target_events AS (
           SELECT id
           FROM outbox_events
           WHERE dispatched = FALSE
             AND is_dead = FALSE
             AND attempts < max_attempts
             AND (lease_expires_at IS NULL OR lease_expires_at < CURRENT_TIMESTAMP)
           ORDER BY id ASC
           LIMIT $1
           FOR UPDATE SKIP LOCKED
         )
         UPDATE outbox_events oe
         SET claim_token = $2,
             claimed_by = $3,
             lease_expires_at = CURRENT_TIMESTAMP + ($4 * INTERVAL '1 second'),
             attempts = oe.attempts + 1
         FROM target_events te
         WHERE oe.id = te.id
         RETURNING oe.id, oe.job_id, oe.payload, oe.attempts, oe.max_attempts, oe.claim_token`,
        [this.batchSize, claimToken, this.instanceId, this.leaseDurationSeconds]
      );

      await client.query("COMMIT");
      return rows;
    } catch (err) {
      await client.query("ROLLBACK").catch(() => {});
      throw err;
    } finally {
      client.release();
    }
  }

  async processEvent(event) {
    const { id, payload, claim_token, attempts, max_attempts } = event;
    const isExhausted = attempts >= max_attempts;

    try {
      // Out-of-transaction network publish to BullMQ
      await enqueueJob(this.jobQueue, payload);

      // Conditional settlement: token must still match
      await this.pool.query(
        `UPDATE outbox_events
         SET dispatched = TRUE,
             dispatched_at = CURRENT_TIMESTAMP,
             lease_expires_at = NULL,
             is_dead = FALSE
         WHERE id = $1 AND claim_token = $2`,
        [id, claim_token]
      );
    } catch (publishErr) {
      console.error(JSON.stringify({
        level: isExhausted ? "fatal" : "warn",
        service: "outbox-dispatcher",
        eventId: id,
        attempts,
        isDead: isExhausted,
        error: publishErr.message
      }));

      // If exhausted, mark is_dead = true; otherwise release lease for retry
      await this.pool.query(
        `UPDATE outbox_events
         SET last_error = $2,
             lease_expires_at = NULL,
             is_dead = $3
         WHERE id = $1 AND claim_token = $4`,
        [id, publishErr.message.slice(0, 2000), isExhausted, claim_token]
      ).catch(e => {
        console.error("Failed to persist outbox error status:", e.message);
      });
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
      service: "outbox-dispatcher",
      message: "Outbox dispatcher stopped"
    }));
  }
}

module.exports = OutboxDispatcher;
