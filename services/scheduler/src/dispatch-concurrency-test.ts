
import dotenv from "dotenv";
import path from "node:path";

dotenv.config({
  path: path.resolve(process.cwd(), "../../.env"),
});

async function runConcurrencyTest() {
  const { pool } = await import("./config/database.js");

  const { claimJobDispatch } = await import(
    "./repositories/job.repository.js"
  );

  const jobId = "3fdbe28e-d6fe-4d55-bac3-76455e535d62";
  const workerId = "91834157-1e81-4599-b306-34ba440b2fcc";

  try {
    console.log("\nStarting duplicate dispatch test...\n");

    const job = await pool.query(
      `SELECT id, status FROM jobs WHERE id = $1`,
      [jobId]
    );

    if (job.rows.length === 0 || job.rows[0].status !== "QUEUED") {
      throw new Error("Test job does not exist or is not QUEUED.");
    }

    console.log("Test job:", jobId);
    console.log("Worker:", workerId);

    // Simulate two schedulers claiming the same job simultaneously.
    const results = await Promise.all([
      claimJobDispatch(jobId, workerId, 60),
      claimJobDispatch(jobId, workerId, 60),
    ]);

    const successfulClaims = results.filter(
      (result) => result !== null
    );

    console.log("\nScheduler A:", results[0]);
    console.log("\nScheduler B:", results[1]);
    console.log("\nSuccessful claims:", successfulClaims.length);

    if (successfulClaims.length === 1) {
      console.log(
        "\nPASS: Only one scheduler acquired dispatch ownership."
      );
    } else {
      console.error(
        "\nFAIL: Expected exactly one successful claim."
      );
      process.exitCode = 1;
    }
  } catch (error) {
    console.error("Concurrency test failed:", error);
    process.exitCode = 1;
  } finally {
    // Keep test records for database inspection.
    await pool.end();
  }
}

void runConcurrencyTest();
