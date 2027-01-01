
import { pool } from "../config/database.js";

export interface ClaimedDispatch {
  job_id: string;
  worker_id: string;
  dispatch_token: string;
  lease_expires_at: Date;
}

/**
 * Atomically acquire dispatch ownership for a queued job.
 *
 * A new dispatch record is created for a new job.
 * An expired CLAIMED record can be reclaimed.
 * PUBLISHED records cannot be reclaimed.
 *
 * When reclaiming an expired record, its original worker_id
 * is preserved to keep BullMQ's deterministic job ID on the
 * same worker-specific queue.
 */
export async function claimJobDispatch(
  jobId: string,
  workerId: string,
  leaseSeconds = 60
): Promise<ClaimedDispatch | null> {
  const client = await pool.connect();

  try {
    await client.query("BEGIN");

    // Ensure the job still exists and is eligible for dispatch.
    const jobResult = await client.query(
      `
        SELECT id
        FROM jobs
        WHERE id = $1
          AND status = 'QUEUED'
        FOR UPDATE
      `,
      [jobId]
    );

    if (jobResult.rows.length === 0) {
      await client.query("COMMIT");
      return null;
    }

    // Insert a new dispatch record or reclaim an expired claim.
    const result = await client.query<ClaimedDispatch>(
      `
        INSERT INTO job_dispatches (
          job_id,
          worker_id,
          status,
          lease_expires_at
        )
        VALUES (
          $1,
          $2,
          'CLAIMED',
          NOW() + ($3 * INTERVAL '1 second')
        )
        ON CONFLICT (job_id)
        DO UPDATE SET
          status = 'CLAIMED',
          dispatch_token = gen_random_uuid(),
          lease_expires_at =
            NOW() + ($3 * INTERVAL '1 second'),
          updated_at = NOW()
        WHERE job_dispatches.status = 'CLAIMED'
          AND job_dispatches.lease_expires_at <= NOW()
        RETURNING
          job_id,
          worker_id,
          dispatch_token,
          lease_expires_at
      `,
      [jobId, workerId, leaseSeconds]
    );

    await client.query("COMMIT");

    return result.rows[0] ?? null;
  } catch (error) {
    await client.query("ROLLBACK");
    throw error;
  } finally {
    client.release();
  }
}

/**
 * Mark a dispatch as published after BullMQ accepts the job.
 * Only the owner holding the matching dispatch token can do this.
 */
export async function markDispatchPublished(
  jobId: string,
  dispatchToken: string
): Promise<boolean> {
  const result = await pool.query(
    `
      UPDATE job_dispatches
      SET
        status = 'PUBLISHED',
        published_at = NOW(),
        updated_at = NOW()
      WHERE job_id = $1
        AND dispatch_token = $2
        AND status = 'CLAIMED'
        AND lease_expires_at > NOW()
      RETURNING job_id
    `,
    [jobId, dispatchToken]
  );

  return result.rowCount === 1;
}

/**
 * Release a claim if publishing failed.
 * The token prevents deleting another scheduler's claim.
 */
export async function releaseDispatchClaim(
  jobId: string,
  dispatchToken: string
): Promise<void> {
  await pool.query(
    `
      DELETE FROM job_dispatches
      WHERE job_id = $1
        AND dispatch_token = $2
        AND status = 'CLAIMED'
    `,
    [jobId, dispatchToken]
  );
}
