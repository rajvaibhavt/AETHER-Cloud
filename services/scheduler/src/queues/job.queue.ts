
import { Queue } from "bullmq";
import { redisConnection } from "../config/redis.js";

export interface QueueJobData {
  jobId: string;
}

export function createWorkerQueue(workerId: string) {
  return new Queue<QueueJobData>(
    `aether-worker-${workerId}`,
    {
      connection: redisConnection,
      defaultJobOptions: {
        attempts: 3,
        backoff: {
          type: "exponential",
          delay: 2000,
        },
        removeOnComplete: 1000,
        removeOnFail: false,
      },
    }
  );
}
