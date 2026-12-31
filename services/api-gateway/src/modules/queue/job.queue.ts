
import { Queue } from "bullmq";
import { redisConnection } from "../../config/redis.js";

export const jobQueue = new Queue("aether-job-queue", {
  connection: redisConnection,

  defaultJobOptions: {
    // Default retry policy.
    // Individual jobs can override this using their max_attempts value.
    attempts: 3,

    // Retry delay increases exponentially:
    // 2 seconds, 4 seconds, 8 seconds...
    backoff: {
      type: "exponential",
      delay: 2000,
    },

    // Keep the latest 1000 completed jobs in Redis.
    removeOnComplete: 1000,

    // Retain failed jobs for inspection.
    removeOnFail: false,
  },
});
