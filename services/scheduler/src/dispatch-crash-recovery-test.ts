
import dotenv from "dotenv";
import path from "node:path";

dotenv.config({
  path: path.resolve(process.cwd(), "../../.env"),
});

async function runCrashRecoveryTest() {
  const { pool } = await import("./config/database.js");

  const {
    claimJobDispatch,
    markDispatchPublished,
  } = await import("./repositories/job.repository.js");

  let testJobId: string | undefined;

  try {
    console.log("\nStarting scheduler crash-recovery test...\n");

    const userResult = await pool.query(
      "SELECT id FROM users LIMIT 1"
    );

    const workerResult = await pool.query(
      "SELECT id FROM workers ORDER BY created_at LIMIT 2"
    );

    const userId = userResult.rows[0]?.id;
    const workerA = workerResult.rows[0]?.id;
    const workerB = workerResult.rows[1]?.id ?? workerA;

    if (!userId || !workerA || !workerB) {
      throw new Error("Test user and worker records are required.");
    }

    // Create an isolated test job.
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

    console.log("Test job:", testJobId);

    // Scheduler A acquires dispatch ownership.
    const schedulerA = await claimJobDispatch(
      testJobId,
      workerA,
      60
    );

    if (!schedulerA) {
      throw new Error("Scheduler A could not acquire ownership.");
    }

    console.log("PASS: Scheduler A acquired dispatch ownership.");
    console.log("Scheduler A token:", schedulerA.dispatch_token);

    // Simulate Scheduler A crashing before Redis publication.
    // Force expiry rather than waiting 60 seconds.
    await pool.query(
      `
        UPDATE job_dispatches
        SET lease_expires_at = NOW() - INTERVAL '1 second'
        WHERE job_id = $1
          AND dispatch_token = $2
          AND status = 'CLAIMED'
      `,
      [testJobId, schedulerA.dispatch_token]
    );

    console.log("Simulated Scheduler A crash.");

    // Scheduler B attempts to reclaim the expired dispatch.
    const schedulerB = await claimJobDispatch(
      testJobId,
      workerB,
      60
    );

    if (!schedulerB) {
      throw new Error("Scheduler B could not reclaim the dispatch.");
    }

    if (schedulerB.dispatch_token === schedulerA.dispatch_token) {
      throw new Error("Scheduler B reused Scheduler A's token.");
    }

    console.log("PASS: Scheduler B reclaimed expired ownership.");
    console.log("Scheduler B token:", schedulerB.dispatch_token);

    // Scheduler A's old token must no longer be accepted.
    const stalePublication = await markDispatchPublished(
      testJobId,
      schedulerA.dispatch_token
    );

    if (stalePublication) {
      throw new Error("Stale Scheduler A token was accepted.");
    }

    console.log("PASS: Stale Scheduler A publication rejected.");

    // Scheduler B confirms publication in PostgreSQL.
    const published = await markDispatchPublished(
      testJobId,
      schedulerB.dispatch_token
    );

    if (!published) {
      throw new Error("Scheduler B could not mark dispatch published.");
    }

    console.log("PASS: Scheduler B marked dispatch PUBLISHED.");

    // Verify final database state.
    const finalResult = await pool.query(
      `
        SELECT
          status,
          dispatch_token,
          worker_id,
          published_at
        FROM job_dispatches
        WHERE job_id = $1
      `,
      [testJobId]
    );

    const finalDispatch = finalResult.rows[0];

    if (
      !finalDispatch ||
      finalDispatch.status !== "PUBLISHED" ||
      finalDispatch.dispatch_token !== schedulerB.dispatch_token
    ) {
      throw new Error("Final dispatch state is incorrect.");
    }

    console.log("\nFinal dispatch status:", finalDispatch.status);
    console.log("Final worker:", finalDispatch.worker_id);
    console.log("\nAll crash-recovery tests passed.");
  } catch (error) {
    console.error("\nCrash-recovery test failed:", error);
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

void runCrashRecoveryTest();
