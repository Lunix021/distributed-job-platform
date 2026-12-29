// Stable IDs let BullMQ deduplicate a repeated outbox handoff.
function enqueueJob(queue, { jobId, priority, attempts, backoff }) {
  return queue.add("process-job", { jobId }, {
    jobId,
    priority: priority === "high" ? 1 : priority === "medium" ? 5 : 10,
    attempts: attempts || 3,
    backoff: backoff || { type: "exponential", delay: 1000 },
    removeOnComplete: { age: 86400, count: 1000 },
    removeOnFail: { age: 604800, count: 5000 }
  });
}

module.exports = enqueueJob;
