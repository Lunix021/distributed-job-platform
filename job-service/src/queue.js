const IORedis = require("ioredis");
const { Queue } = require("bullmq");

const connection = new IORedis(process.env.REDIS_URL || "redis://localhost:6379", {
  maxRetriesPerRequest: null
});
const jobQueue = new Queue("background-jobs", { connection });

module.exports = { connection, jobQueue };
