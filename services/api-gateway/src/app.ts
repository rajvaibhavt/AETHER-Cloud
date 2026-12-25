
import Fastify from "fastify";
import cors from "@fastify/cors";
import helmet from "@fastify/helmet";
import rateLimit from "@fastify/rate-limit";
import { pool } from "./config/database.js";
import { jobRoutes } from "./modules/jobs/job.routes.js";

export async function buildApp() {
  const app = Fastify({
    logger: true,
    trustProxy: false,
  });

  await app.register(helmet);

  await app.register(cors, {
    origin: false,
  });

  await app.register(rateLimit, {
    max: 100,
    timeWindow: "1 minute",
  });

  // Register job management routes
  await app.register(jobRoutes);

  app.get("/health", async () => {
    return {
      status: "ok",
      service: "aether-api-gateway",
      timestamp: new Date().toISOString(),
    };
  });

  app.get("/ready", async (_request, reply) => {
    try {
      await pool.query("SELECT 1");

      return {
        status: "ready",
        database: "connected",
      };
    } catch {
      return reply.status(503).send({
        status: "not_ready",
        database: "disconnected",
      });
    }
  });

  return app;
}
