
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
const jobId = "60075934-4901-4e06-9434-cc81c08ad06c";
const workerId = "4973ca3b-8e96-4be9-b1aa-85e432e61216";
  try {
    console.log("\nStarting duplicate dispatch test...\n");

    const job = await pool.query(
      `SELECT id, status FROM jobs WHERE id = $1`,
      [jobId]
    );

    if (job.rows.length === 0 || job.rows[0].status !== "QUEUED") {
      throw new Error("Test job does not exist or is not QUEUED.");
    }

    const results = await Promise.all([
      claimJobDispatch(jobId, workerId, 60),
      claimJobDispatch(jobId, workerId, 60),
    ]);

    const successfulClaims = results.filter(
      (result) => result !== null
    );

    console.log("Scheduler A:", results[0]);
    console.log("Scheduler B:", results[1]);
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

runConcurrencyTest();
