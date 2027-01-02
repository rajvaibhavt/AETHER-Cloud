
import dotenv from "dotenv";
import path from "node:path";

dotenv.config({
  path: path.resolve(process.cwd(), "../../.env"),
});

async function runMultiSchedulerConcurrencyTest() {
  const { pool } = await import("./config/database.js");

  const {
    claimJobDispatch,
  } = await import("./repositories/job.repository.js");

  let testJobId: string | undefined;

  try {
    console.log("\nStarting multi-scheduler concurrency test...\n");

    const userResult = await pool.query(
      "SELECT id FROM users LIMIT 1"
    );

    const workerResult = await pool.query(
      "SELECT id FROM workers ORDER BY created_at LIMIT 2"
    );

    const userId = userResult.rows[0]?.id;
    const workerA = workerResult.rows[0]?.id;
    const workerB = workerResult.rows[1]?.id;

    if (!userId || !workerA || !workerB) {
      throw new Error("One user and two worker records are required.");
    }

    const jobResult = await pool.query(
      `
        INSERT INTO jobs (
          user_id,
          job_type,
          priority,
          payload,
          max_attempts
        )
        VALUES ($1, 'DATA_ANALYSIS', 5, '{}'::jsonb, 3)
        RETURNING id
      `,
      [userId]
    );

    testJobId = jobResult.rows[0]?.id;

    if (!testJobId) {
      throw new Error("Could not create test job.");
    }

    console.log("Temporary job:", testJobId);
    console.log("Scheduler A and B attempting simultaneous claims...\n");

    // Both scheduler instances attempt to claim the same job.
    const [claimA, claimB] = await Promise.all([
      claimJobDispatch(testJobId, workerA, 60),
      claimJobDispatch(testJobId, workerB, 60),
    ]);

    const successfulClaims = [claimA, claimB].filter(
      (claim) => claim !== null
    );

    if (successfulClaims.length !== 1) {
      throw new Error(
        `Expected exactly one successful claim, received ${successfulClaims.length}.`
      );
    }

    console.log("PASS: Exactly one scheduler acquired ownership.");

    if (claimA) {
      console.log("Scheduler A: CLAIMED");
      console.log("Scheduler B: REJECTED");
      console.log("Winning token:", claimA.dispatch_token);
    } else {
      console.log("Scheduler A: REJECTED");
      console.log("Scheduler B: CLAIMED");
      console.log("Winning token:", claimB?.dispatch_token);
    }

    // Verify the database contains exactly one dispatch record.
    const dispatchResult = await pool.query(
      `
        SELECT
          job_id,
          worker_id,
          status,
          dispatch_token
        FROM job_dispatches
        WHERE job_id = $1
      `,
      [testJobId]
    );

    if (dispatchResult.rows.length !== 1) {
      throw new Error("Expected exactly one dispatch record.");
    }

    const dispatch = dispatchResult.rows[0];
    const winningClaim = successfulClaims[0];

    if (
      dispatch.dispatch_token !== winningClaim?.dispatch_token
    ) {
      throw new Error("Database token does not match winning claim.");
    }

    console.log("PASS: Exactly one dispatch record exists.");
    console.log("PASS: Database token matches the winning scheduler.");

    console.log("\nAll multi-scheduler concurrency tests passed.");
  } catch (error) {
    console.error("\nConcurrency test failed:", error);
    process.exitCode = 1;
  } finally {
    if (testJobId) {
      await pool.query(
        "DELETE FROM jobs WHERE id = $1",
        [testJobId]
      );

      console.log("Temporary test job cleaned up.");
    }

    await pool.end();
  }
}

void runMultiSchedulerConcurrencyTest();
