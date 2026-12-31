
import { pool } from "../config/database.js";

const RECOVERY_INTERVAL_MS = 10_000;
const BATCH_SIZE = 20;

let recoveryRunning = false;

interface ExpiredJob {
  id: string;
  max_attempts: number;
}

async function recoverExpiredJobs(): Promise<void> {
  if (recoveryRunning) return;

  recoveryRunning = true;

  let client;

  try {
    client = await pool.connect();

    await client.query("BEGIN");

    const expiredJobs = await client.query<ExpiredJob>(
      `
        SELECT id, max_attempts
        FROM jobs
        WHERE status = 'RUNNING'
          AND lease_expires_at IS NOT NULL
          AND lease_expires_at <= NOW()
        ORDER BY lease_expires_at
        LIMIT $1
        FOR UPDATE SKIP LOCKED
      `,
      [BATCH_SIZE]
    );

    for (const job of expiredJobs.rows) {
      const attemptsResult = await client.query<{
        attempt_count: number;
      }>(
        `
          SELECT COUNT(*)::int AS attempt_count
          FROM job_attempts
          WHERE job_id = $1::uuid
        `,
        [job.id]
      );

      const attemptCount =
        attemptsResult.rows[0]?.attempt_count ?? 0;

      await client.query(
        `
          UPDATE job_attempts
          SET status = 'FAILED',
              completed_at = NOW(),
              error_message = 'Worker lease expired'
          WHERE job_id = $1::uuid
            AND status = 'RUNNING'
        `,
        [job.id]
      );

      if (attemptCount >= job.max_attempts) {
        await client.query(
          `
            UPDATE jobs
            SET status = 'DEAD_LETTER',
                lease_owner = NULL,
                lease_expires_at = NULL,
                lease_token = NULL,
                completed_at = NOW(),
                updated_at = NOW()
            WHERE id = $1::uuid
          `,
          [job.id]
        );

        console.log(`Recovery: job exhausted attempts: ${job.id}`);
        continue;
      }

      await client.query(
        `
          UPDATE jobs
          SET status = 'RETRY_WAIT',
              lease_owner = NULL,
              lease_expires_at = NULL,
              lease_token = NULL,
              updated_at = NOW()
          WHERE id = $1::uuid
        `,
        [job.id]
      );

      await client.query(
        `
          INSERT INTO outbox_events (
            event_type,
            aggregate_id,
            payload
          )
          VALUES (
            'JOB_RECOVERY_REQUESTED',
            $1::uuid,
            jsonb_build_object('jobId', $1::uuid::text)
          )
        `,
        [job.id]
      );

      console.log(`Recovery: job scheduled: ${job.id}`);
    }

    await client.query("COMMIT");
  } catch (error) {
    if (client) {
      try {
        await client.query("ROLLBACK");
      } catch (rollbackError) {
        console.error("Recovery rollback failed:", rollbackError);
      }
    }

    console.error("Recovery service error:", error);
  } finally {
    client?.release();
    recoveryRunning = false;
  }
}

export function startRecoveryService(): NodeJS.Timeout {
  console.log("AETHER Recovery Service started");

  void recoverExpiredJobs();

  return setInterval(() => {
    void recoverExpiredJobs();
  }, RECOVERY_INTERVAL_MS);
}
