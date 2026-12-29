const crypto = require("crypto");
const fs = require("fs");
const sharp = require("sharp");
const nodemailer = require("nodemailer");
const storage = require("../../shared/storage");

class JobProcessor {
  constructor(pool, options = {}) {
    this.pool = pool;
    this.workerId = `${process.env.HOSTNAME || "worker"}:${process.pid}:${crypto.randomUUID().slice(0, 8)}`;
    this.leaseDurationSeconds = options.leaseDurationSeconds || 60;
    this.heartbeatIntervalMs = options.heartbeatIntervalMs || 20000;
    this.publisher = options.publisher || null; // Optional Redis client for pub/sub events
    this.cachedMailTransporter = null;
  }

  async publishJobEvent(event, jobData) {
    if (!this.publisher) return;
    try {
      const payload = JSON.stringify({
        event,
        timestamp: new Date().toISOString(),
        ...jobData
      });
      await this.publisher.publish("taskflow:job-events", payload);
    } catch (err) {
      // Non-fatal logging for telemetry
    }
  }

  async process(queueJob) {
    const { jobId } = queueJob.data;
    const executionToken = crypto.randomUUID();
    const abortController = new AbortController();

    // 1. Atomic Claim with Fencing Token and Lease Duration
    const claimRes = await this.pool.query(
      `UPDATE jobs
       SET status = 'running',
           attempts = attempts + 1,
           execution_token = $1,
           locked_by = $2,
           lease_expires_at = CURRENT_TIMESTAMP + ($3 * INTERVAL '1 second'),
           last_heartbeat_at = CURRENT_TIMESTAMP,
           started_at = COALESCE(started_at, CURRENT_TIMESTAMP),
           error_message = NULL
       WHERE id = $4 AND status = 'queued'
       RETURNING id, user_id, type, payload, attempts`,
      [executionToken, this.workerId, this.leaseDurationSeconds, jobId]
    );

    if (claimRes.rowCount === 0) {
      console.log(JSON.stringify({
        level: "info",
        service: "worker",
        jobId,
        message: "Job not in queued status or already claimed, skipping execution"
      }));
      return { skipped: true };
    }

    const job = claimRes.rows[0];
    await this.publishJobEvent("job_started", { jobId, status: "running", workerId: this.workerId, userId: job.user_id });

    let isHeartbeating = false;
    let consecutiveHeartbeatFailures = 0;

    // 2. Non-overlapping Periodic Heartbeat Loop
    const heartbeatTimer = setInterval(async () => {
      if (isHeartbeating || abortController.signal.aborted) return;
      isHeartbeating = true;
      try {
        const hbRes = await this.pool.query(
          `UPDATE jobs
           SET lease_expires_at = CURRENT_TIMESTAMP + ($1 * INTERVAL '1 second'),
               last_heartbeat_at = CURRENT_TIMESTAMP
           WHERE id = $2
             AND execution_token = $3
             AND status = 'running'
             AND lease_expires_at >= CURRENT_TIMESTAMP`,
          [this.leaseDurationSeconds, jobId, executionToken]
        );

        if (hbRes.rowCount === 0) {
          console.warn(JSON.stringify({
            level: "warn",
            service: "worker",
            jobId,
            message: "Heartbeat failed: lease lost or already expired. Aborting execution."
          }));
          abortController.abort();
          clearInterval(heartbeatTimer);
        } else {
          consecutiveHeartbeatFailures = 0;
        }
      } catch (hbErr) {
        consecutiveHeartbeatFailures++;
        console.error(JSON.stringify({
          level: "error",
          service: "worker",
          jobId,
          message: `Heartbeat query failed (${consecutiveHeartbeatFailures}/2)`,
          error: hbErr.message
        }));
        if (consecutiveHeartbeatFailures >= 2) {
          console.warn(JSON.stringify({
            level: "warn",
            service: "worker",
            jobId,
            message: "Consecutive heartbeat failures exceeded threshold. Aborting execution."
          }));
          abortController.abort();
          clearInterval(heartbeatTimer);
        }
      } finally {
        isHeartbeating = false;
      }
    }, this.heartbeatIntervalMs);

    try {
      console.log(JSON.stringify({
        level: "info",
        service: "worker",
        jobId,
        event: "started",
        type: job.type,
        workerId: this.workerId,
        executionToken
      }));

      // 3. Execute Real Business Logic
      const output = await this.executeBusinessLogic(job, abortController.signal);

      if (abortController.signal.aborted) {
        throw new Error("Job execution aborted due to lost lease or database heartbeat failure.");
      }

      // 4. Fenced Terminal Completion Update
      const completeRes = await this.pool.query(
        `UPDATE jobs
         SET status = 'completed',
             result = $2::jsonb,
             error_message = NULL,
             completed_at = CURRENT_TIMESTAMP,
             lease_expires_at = NULL,
             execution_token = NULL,
             locked_by = NULL
         WHERE id = $1
           AND execution_token = $3
           AND status = 'running'
           AND lease_expires_at >= CURRENT_TIMESTAMP`,
        [jobId, JSON.stringify(output), executionToken]
      );

      if (completeRes.rowCount === 0) {
        console.error(JSON.stringify({
          level: "error",
          service: "worker",
          jobId,
          message: "Fencing violation: completion update rejected (lease expired or token superseded)."
        }));
        return { fenced: true };
      }

      await this.publishJobEvent("job_completed", { jobId, status: "completed", result: output, userId: job.user_id });
      console.log(JSON.stringify({ level: "info", service: "worker", jobId, event: "completed" }));
      return output;
    } catch (error) {
      if (!abortController.signal.aborted) {
        await this.handleProcessingFailure(jobId, executionToken, queueJob, error, job.user_id);
      }
      throw error; // Let BullMQ initiate retry backoff schedule
    } finally {
      clearInterval(heartbeatTimer);
    }
  }

  async handleProcessingFailure(jobId, executionToken, queueJob, error, userId) {
    const maxAttempts = queueJob.opts.attempts || 3;
    const isFinalAttempt = (queueJob.attemptsMade + 1) >= maxAttempts;

    const errorDetails = {
      message: error.message,
      stack: error.stack ? error.stack.slice(0, 1500) : null,
      failedAt: new Date().toISOString(),
      attempt: queueJob.attemptsMade + 1,
      maxAttempts
    };

    if (isFinalAttempt) {
      const res = await this.pool.query(
        `UPDATE jobs
         SET status = 'failed',
             error_message = $2,
             error_details = $3::jsonb,
             completed_at = CURRENT_TIMESTAMP,
             lease_expires_at = NULL,
             execution_token = NULL,
             locked_by = NULL
         WHERE id = $1
           AND execution_token = $4
           AND status = 'running'
           AND lease_expires_at >= CURRENT_TIMESTAMP`,
        [jobId, error.message.slice(0, 2000), JSON.stringify(errorDetails), executionToken]
      ).catch(e => {
        console.error("Failed to persist permanent job failure:", e.message);
      });

      if (res && res.rowCount > 0) {
        await this.publishJobEvent("job_failed", { jobId, status: "failed", error: error.message, userId });
        console.log(JSON.stringify({
          level: "warn",
          service: "worker",
          jobId,
          event: "final_failure",
          attemptsMade: queueJob.attemptsMade + 1
        }));
      }
    } else {
      const res = await this.pool.query(
        `UPDATE jobs
         SET status = 'queued',
             error_message = $2,
             error_details = $3::jsonb,
             locked_by = NULL,
             execution_token = NULL,
             lease_expires_at = NULL
         WHERE id = $1
           AND execution_token = $4
           AND status = 'running'
           AND lease_expires_at >= CURRENT_TIMESTAMP`,
        [jobId, error.message.slice(0, 2000), JSON.stringify(errorDetails), executionToken]
      ).catch(e => {
        console.error("Failed to persist retry state:", e.message);
      });

      if (res && res.rowCount > 0) {
        await this.publishJobEvent("job_retrying", { jobId, status: "queued", attempt: queueJob.attemptsMade + 1, userId });
        console.log(JSON.stringify({
          level: "info",
          service: "worker",
          jobId,
          event: "retry_reset",
          attemptsMade: queueJob.attemptsMade + 1,
          nextStep: "delayed_in_bullmq"
        }));
      }
    }
  }

  async executeBusinessLogic(job, abortSignal) {
    if (abortSignal && abortSignal.aborted) {
      throw new Error("Execution cancelled before starting");
    }

    const startTime = Date.now();

    switch (job.type) {
      case "image_processing":
        return await this.executeImageTask(job, abortSignal, startTime);
      case "email":
        return await this.executeEmailTask(job, abortSignal, startTime);
      case "report_generation":
        return await this.executeReportTask(job, abortSignal, startTime);
      default:
        throw new Error(`Unsupported job type: ${job.type}`);
    }
  }

  async executeImageTask(job, abortSignal, startTime) {
    storage.ensureDirs();
    const { imageKey = "uploads/demo.png", operation = "resize", width = 800, height = 600, quality = 80 } = job.payload;

    if (imageKey !== "uploads/demo.png" && !storage.isOwnedUpload(imageKey, job.user_id)) {
      throw new Error("Image upload is unavailable to this account");
    }
    const inputPath = storage.resolveSafe(imageKey);
    const inputStats = await fs.promises.stat(inputPath).catch(() => {
      throw new Error("Source image was not found");
    });
    const imageOptions = { limitInputPixels: 25_000_000 };
    const meta = await sharp(inputPath, imageOptions).metadata();
    if (!["jpeg", "png", "webp", "gif"].includes(meta.format)) {
      throw new Error("Unsupported source image format");
    }
    if (operation === "resize" && width * height > 25_000_000) {
      throw new Error("Output exceeds the 25 megapixel limit");
    }

    const outputExt = operation === "compress" ? "webp" : (meta.format || "png");
    const outputFileName = `${job.id}-${crypto.randomUUID()}-${operation}.${outputExt}`;
    const outputKey = `processed/${outputFileName}`;
    const outputPath = storage.resolveSafe(outputKey);

    if (abortSignal && abortSignal.aborted) {
      throw new Error("Task aborted before image transform");
    }

    let pipeline = sharp(inputPath, imageOptions);
    let targetDimensions;

    if (operation === "resize") {
      const targetW = Number(width) || 800;
      const targetH = Number(height) || 600;
      pipeline = pipeline.resize({
        width: targetW,
        height: targetH,
        fit: "cover",
        position: "center"
      });
      targetDimensions = { width: targetW, height: targetH };
    } else if (operation === "compress") {
      pipeline = pipeline.webp({ quality: Math.min(100, Math.max(1, Number(quality) || 80)) });
      targetDimensions = { width: meta.width || 800, height: meta.height || 600 };
    }

    await pipeline.toFile(outputPath);

    const outputStats = await fs.promises.stat(outputPath);
    const outMeta = await sharp(outputPath).metadata();
    const durationMs = Date.now() - startTime;
    const reductionRatio = ((1 - (outputStats.size / inputStats.size)) * 100).toFixed(1);

    return {
      success: true,
      operation,
      inputKey: imageKey,
      outputKey,
      viewUrl: `/api/files/view?key=${encodeURIComponent(outputKey)}`,
      downloadUrl: `/api/files/download?key=${encodeURIComponent(outputKey)}`,
      dimensions: targetDimensions,
      outputDimensions: { width: outMeta.width, height: outMeta.height },
      originalDimensions: { width: meta.width, height: meta.height },
      originalSizeBytes: inputStats.size,
      outputSizeBytes: outputStats.size,
      reduction: `${reductionRatio}%`,
      format: outMeta.format,
      durationMs
    };
  }

  async getMailTransporter() {
    if (this.cachedMailTransporter) return this.cachedMailTransporter;

    if (!process.env.SMTP_HOST) {
      throw new Error("Email delivery requires a configured SMTP server");
    }
    const secure = process.env.SMTP_SECURE === "true";
    this.cachedMailTransporter = nodemailer.createTransport({
      host: process.env.SMTP_HOST,
      port: Number(process.env.SMTP_PORT || (secure ? 465 : 587)),
      secure,
      requireTLS: !secure,
      auth: process.env.SMTP_USER ? {
        user: process.env.SMTP_USER,
        pass: process.env.SMTP_PASS
      } : undefined,
      connectionTimeout: 3000,
      greetingTimeout: 3000,
      socketTimeout: 10000
    });

    return this.cachedMailTransporter;
  }

  async executeEmailTask(job, abortSignal, startTime) {
    if (abortSignal && abortSignal.aborted) {
      throw new Error("Task aborted before email dispatch");
    }

    const { to, subject, message } = job.payload;
    if (process.env.NODE_ENV === "production") {
      const recipients = (process.env.SMTP_ALLOWED_RECIPIENTS || "").toLowerCase().split(",").map(value => value.trim());
      if (!recipients.includes(to.toLowerCase())) throw new Error("Email recipient is not enabled for delivery");
    }
    const transporter = await this.getMailTransporter();

    const mailOptions = {
      from: process.env.SMTP_FROM || '"TaskFlow System" <no-reply@taskflow.dev>',
      to,
      subject: `[TaskFlow] ${subject}`,
      text: message,
      disableFileAccess: true,
      disableUrlAccess: true
    };

    const info = await transporter.sendMail(mailOptions);
    if (!info.accepted?.length) throw new Error("SMTP server did not accept the recipient");
    const durationMs = Date.now() - startTime;

    return {
      success: true,
      messageId: info.messageId,
      recipient: to,
      subject,
      accepted: info.accepted,
      durationMs,
      sentAt: new Date().toISOString()
    };
  }

  async executeReportTask(job, abortSignal, startTime) {
    storage.ensureDirs();
    const { reportType = "weekly", from, to } = job.payload;

    if (abortSignal && abortSignal.aborted) {
      throw new Error("Task aborted before report query");
    }

    // Query job metrics from PostgreSQL for the requested timeframe
    const queryRes = await this.pool.query(
      `SELECT id, type, status, priority, attempts,
              created_at, started_at, completed_at,
              CASE
                WHEN completed_at IS NOT NULL AND started_at IS NOT NULL
                THEN ROUND(EXTRACT(EPOCH FROM (completed_at - started_at)) * 1000)
                ELSE NULL
              END AS duration_ms
       FROM jobs
       WHERE user_id = $1
         AND created_at >= ($2::date::timestamp AT TIME ZONE 'UTC')
         AND created_at < (($3::date + 1)::timestamp AT TIME ZONE 'UTC')
       ORDER BY created_at DESC, id DESC
       LIMIT 500`,
      [job.user_id, from, to]
    );

    const rows = queryRes.rows || [];
    let completedCount = 0;
    let failedCount = 0;
    let totalDuration = 0;
    let measuredJobs = 0;

    for (const r of rows) {
      if (r.status === "completed") completedCount++;
      if (r.status === "failed") failedCount++;
      if (r.duration_ms != null) {
        totalDuration += Number(r.duration_ms);
        measuredJobs++;
      }
    }

    const avgDuration = measuredJobs > 0 ? Math.round(totalDuration / measuredJobs) : 0;
    const successRate = rows.length > 0 ? ((completedCount / rows.length) * 100).toFixed(1) : "0.0";

    // Generate CSV content
    const csvHeader = "ID,Type,Status,Priority,Attempts,CreatedAt,CompletedAt,DurationMs\n";
    const csvBody = rows.map(r =>
      `"${r.id}","${r.type}","${r.status}","${r.priority}",${r.attempts},"${r.created_at || ""}","${r.completed_at || ""}",${r.duration_ms ?? ""}`
    ).join("\n");

    const reportFileName = `report-${job.id}-${crypto.randomUUID()}.csv`;
    const reportKey = `reports/${reportFileName}`;
    const reportPath = storage.resolveSafe(reportKey);

    await fs.promises.writeFile(reportPath, csvHeader + csvBody, "utf8");
    const stat = await fs.promises.stat(reportPath);
    const durationMs = Date.now() - startTime;

    return {
      success: true,
      reportType,
      from,
      to,
      reportKey,
      ownerScoped: true,
      downloadUrl: `/api/files/download?key=${encodeURIComponent(reportKey)}`,
      totalRows: rows.length,
      fileSizeBytes: stat.size,
      summary: {
        totalJobs: rows.length,
        completed: completedCount,
        failed: failedCount,
        successRate: `${successRate}%`,
        avgDurationMs: avgDuration
      },
      durationMs,
      generatedAt: new Date().toISOString()
    };
  }
}

module.exports = JobProcessor;
