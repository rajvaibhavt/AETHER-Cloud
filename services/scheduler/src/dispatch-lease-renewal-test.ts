
import dotenv from "dotenv";
import path from "node:path";

dotenv.config({
  path: path.resolve(process.cwd(), "../../.env"),
});

async function runLeaseRenewalTest() {
  const { pool } = await import("./config/database.js");

  const {
    claimJobDispatch,
    renewDispatchClaim,
    markDispatchPublished,
  } = await import("./repositories/job.repository.js");

  let testJobId: string | undefined;

  try {
    console.log("\nStarting dispatch lease renewal tests...\n");

    // Find existing database references.
    const userResult = await pool.query(
      "SELECT id FROM users LIMIT 1"
    );

    const workerResult = await pool.query(
      "SELECT id FROM workers LIMIT 1"
    );

    const userId = userResult.rows[0]?.id;
    const workerId = workerResult.rows[0]?.id;

    if (!userId || !workerId) {
      throw new Error("A test user and worker must exist.");
    }

    // Create our own temporary test job.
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

    console.log("Temporary test job:", testJobId);

    // Test 1: Acquire dispatch ownership.
    const dispatch = await claimJobDispatch(
      testJobId,
      workerId,
      60
    );

    if (!dispatch) {
      throw new Error("Initial dispatch claim failed.");
    }

    console.log("PASS: Initial dispatch claim acquired.");

    // Test 2: Renew with the correct token.
    const renewed = await renewDispatchClaim(
      testJobId,
      dispatch.dispatch_token,
      60
    );

    if (!renewed) {
      throw new Error("Valid dispatch lease renewal failed.");
    }

    console.log("PASS: Active lease renewed.");

    // Test 3: Renew with an incorrect token.
    const wrongTokenRenewal = await renewDispatchClaim(
      testJobId,
      "00000000-0000-0000-0000-000000000000",
      60
    );

    if (wrongTokenRenewal) {
      throw new Error("Incorrect token was accepted.");
    }

    console.log("PASS: Incorrect token rejected.");

    // Test 4: Force the claim to expire.
    await pool.query(
      `
        UPDATE job_dispatches
        SET lease_expires_at = NOW() - INTERVAL '1 second'
        WHERE job_id = $1
          AND dispatch_token = $2
      `,
      [testJobId, dispatch.dispatch_token]
    );

    const expiredRenewal = await renewDispatchClaim(
      testJobId,
      dispatch.dispatch_token,
      60
    );

    if (expiredRenewal) {
      throw new Error("Expired lease was renewed.");
    }

    console.log("PASS: Expired lease rejected.");

    // Reclaim the expired dispatch.
    const reclaimed = await claimJobDispatch(
      testJobId,
      workerId,
      60
    );

    if (!reclaimed) {
      throw new Error("Expired dispatch could not be reclaimed.");
    }

    if (reclaimed.dispatch_token === dispatch.dispatch_token) {
      throw new Error("Reclaimed dispatch reused the old token.");
    }

    console.log("PASS: Expired dispatch reclaimed with a new token.");

    // Test 5: Published dispatch cannot be renewed.
    const published = await markDispatchPublished(
      testJobId,
      reclaimed.dispatch_token
    );

    if (!published) {
      throw new Error("Could not mark dispatch as published.");
    }

    const publishedRenewal = await renewDispatchClaim(
      testJobId,
      reclaimed.dispatch_token,
      60
    );

    if (publishedRenewal) {
      throw new Error("Published dispatch was renewed.");
    }

    console.log("PASS: Published dispatch renewal rejected.");

    console.log("\nAll dispatch lease renewal tests passed.");
  } catch (error) {
    console.error("\nDispatch lease renewal test failed:", error);
    process.exitCode = 1;
  } finally {
    // Delete only the temporary job created by this test.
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

void runLeaseRenewalTest();
