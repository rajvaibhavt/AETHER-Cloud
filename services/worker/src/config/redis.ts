
import { Redis } from "ioredis";

export const redisConnection = new Redis({
  host: process.env.REDIS_HOST ?? "127.0.0.1",
  port: Number(process.env.REDIS_PORT ?? 6379),
  maxRetriesPerRequest: null,
  enableReadyCheck: false,
});

redisConnection.on("connect", () => {
  console.log("Worker connected to Redis");
});

redisConnection.on("error", (error: Error) => {
  console.error("Worker Redis error:", error);
});
