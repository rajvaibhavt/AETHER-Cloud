
import { describe, it, expect } from "vitest";
import dotenv from "dotenv";
import { resolve } from "node:path";

dotenv.config({
  path: resolve(process.cwd(), "../../.env"),
});

// Load the application only after environment variables are loaded.
const { buildApp } = await import("../src/app.js");

describe("AETHER API Gateway", () => {
  it("should return a healthy response", async () => {
    const app = await buildApp();

    try {
      const response = await app.inject({
        method: "GET",
        url: "/health",
      });

      expect(response.statusCode).toBe(200);

      expect(response.json()).toMatchObject({
        status: "ok",
        service: "aether-api-gateway",
      });
    } finally {
      await app.close();
    }
  });

  it("should confirm database readiness", async () => {
    const app = await buildApp();

    try {
      const response = await app.inject({
        method: "GET",
        url: "/ready",
      });

      expect(response.statusCode).toBe(200);

      expect(response.json()).toEqual({
        status: "ready",
        database: "connected",
      });
    } finally {
      await app.close();
    }
  });
});
