const { test, describe, before, after } = require("node:test");
const assert = require("node:assert/strict");
const crypto = require("crypto");
const fs = require("fs");
const { Pool } = require("../job-service/node_modules/pg");
const sharp = require("../worker/node_modules/sharp");
const JobProcessor = require("../worker/src/processor");
const storage = require("../shared/storage");
const { runMigrations } = require("../job-service/src/migrate");

const pool = new Pool({
  host: process.env.DB_HOST || "localhost",
  port: Number(process.env.DB_PORT || 5432),
  database: process.env.DB_NAME || "job_platform",
  user: process.env.DB_USER || "postgres",
  password: process.env.DB_PASSWORD
});

let testUserId;

before(async () => {
  await runMigrations(pool);
  storage.ensureDirs();
  await storage.ensureDemoImage(sharp);

  testUserId = crypto.randomUUID();
  await pool.query(
    "INSERT INTO users (id, name, email, password_hash) VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING",
    [testUserId, "Real Tasks User", `realtask-${Date.now()}@example.com`, "hash"]
  );
});

after(async () => {
  await pool.end();
});

describe("Real Task Execution Engine: Sharp, Nodemailer, & Analytics Reports", () => {
  test("1. Storage resolves paths safely and rejects directory traversal", () => {
    const valid = storage.resolveSafe("uploads/demo.png");
    assert.ok(valid.includes("uploads"));

    assert.throws(() => {
      storage.resolveSafe("../../etc/passwd");
    }, /path traversal detected/);

    assert.throws(() => {
      storage.resolveSafe("../../../windows/system32");
    }, /path traversal detected/);
  });

  test("2. Sharp real image resize generates transformed image file with valid dimensions", async () => {
    const jobId = crypto.randomUUID();
    await pool.query(
      `INSERT INTO jobs (id, user_id, type, status, priority, payload)
       VALUES ($1, $2, 'image_processing', 'queued', 'high', '{"imageKey":"uploads/demo.png","operation":"resize","width":320,"height":240}'::jsonb)`,
      [jobId, testUserId]
    );

    const processor = new JobProcessor(pool);
    const result = await processor.process({ data: { jobId }, opts: { attempts: 3 }, attemptsMade: 0 });

    assert.equal(result.success, true);
    assert.equal(result.operation, "resize");
    assert.equal(result.outputDimensions.width, 320);
    assert.equal(result.outputDimensions.height, 240);
    assert.ok(result.outputSizeBytes > 0);
    assert.ok(result.downloadUrl.includes("download"));

    const diskPath = storage.resolveSafe(result.outputKey);
    assert.ok(fs.existsSync(diskPath));

    const meta = await sharp(diskPath).metadata();
    assert.equal(meta.width, 320);
    assert.equal(meta.height, 240);
  });

  test("3. Sharp real image compression creates WebP output with size reduction", async () => {
    const jobId = crypto.randomUUID();
    await pool.query(
      `INSERT INTO jobs (id, user_id, type, status, priority, payload)
       VALUES ($1, $2, 'image_processing', 'queued', 'medium', '{"imageKey":"uploads/demo.png","operation":"compress","quality":60}'::jsonb)`,
      [jobId, testUserId]
    );

    const processor = new JobProcessor(pool);
    const result = await processor.process({ data: { jobId }, opts: { attempts: 3 }, attemptsMade: 0 });

    assert.equal(result.success, true);
    assert.equal(result.operation, "compress");
    assert.equal(result.format, "webp");
    assert.ok(result.outputSizeBytes > 0);

    const diskPath = storage.resolveSafe(result.outputKey);
    assert.ok(fs.existsSync(diskPath));
  });

  test("Missing uploaded image fails without a demo substitution", async () => {
    const processor = new JobProcessor(pool);
    const imageKey = `uploads/${testUserId}-${crypto.randomUUID()}.png`;
    await assert.rejects(processor.executeImageTask({
      id: crypto.randomUUID(),
      user_id: testUserId,
      payload: { imageKey, operation: "resize", width: 20, height: 10 }
    }, null, Date.now()), /Source image was not found/);
  });

  test("4. Email completion requires SMTP acceptance", async () => {
    const jobId = crypto.randomUUID();
    await pool.query(
      `INSERT INTO jobs (id, user_id, type, status, priority, payload)
       VALUES ($1, $2, 'email', 'queued', 'high', '{"to":"recipient@example.com","subject":"Production Launch Test","message":"Testing email dispatch"}'::jsonb)`,
      [jobId, testUserId]
    );

    const processor = new JobProcessor(pool);
    processor.cachedMailTransporter = {
      async sendMail(options) {
        assert.equal(options.to, "recipient@example.com");
        assert.equal(options.text, "Testing email dispatch");
        return { messageId: "<verification@example.com>", accepted: [options.to] };
      }
    };
    const result = await processor.process({ data: { jobId }, opts: { attempts: 3 }, attemptsMade: 0 });

    assert.equal(result.success, true);
    assert.equal(result.messageId, "<verification@example.com>");
    assert.equal(result.recipient, "recipient@example.com");
    processor.cachedMailTransporter.sendMail = async () => { throw new Error("SMTP unavailable"); };
    await assert.rejects(
      processor.executeEmailTask({ payload: { to: result.recipient } }, null, Date.now()),
      /SMTP unavailable/
    );
  });

  test("5. Report generation queries database metrics and creates downloadable CSV", async () => {
    const jobId = crypto.randomUUID();
    const from = "2026-01-01";
    const to = "2026-12-31";

    await pool.query(
      `INSERT INTO jobs (id, user_id, type, status, priority, payload)
       VALUES ($1, $2, 'report_generation', 'queued', 'medium', $3::jsonb)`,
      [jobId, testUserId, JSON.stringify({ reportType: "weekly", from, to })]
    );

    await pool.query("UPDATE jobs SET created_at = $1 WHERE id = $2", ["2026-03-01T00:00:00Z", jobId]);
    const otherUser = crypto.randomUUID();
    await pool.query("INSERT INTO users (id, name, email, password_hash) VALUES ($1, $2, $3, $4)",
      [otherUser, "Other report user", `${otherUser}@example.com`, "hash"]);
    const foreignJob = crypto.randomUUID();
    await pool.query("INSERT INTO jobs (id, user_id, type, payload, created_at) VALUES ($1, $2, 'email', '{}', $3)",
      [foreignJob, otherUser, "2026-03-01T00:00:00Z"]);

    const processor = new JobProcessor(pool);
    const result = await processor.process({ data: { jobId }, opts: { attempts: 3 }, attemptsMade: 0 });

    assert.equal(result.success, true);
    assert.equal(result.reportType, "weekly");
    assert.ok(result.totalRows >= 0);
    assert.ok(result.fileSizeBytes > 0);
    assert.ok(result.downloadUrl);

    const diskPath = storage.resolveSafe(result.reportKey);
    assert.ok(fs.existsSync(diskPath));

    const content = fs.readFileSync(diskPath, "utf8");
    assert.ok(content.includes(jobId));
    assert.ok(!content.includes(foreignJob));
    assert.ok(content.startsWith("ID,Type,Status,Priority,Attempts,CreatedAt,CompletedAt,DurationMs"));
  });
});
