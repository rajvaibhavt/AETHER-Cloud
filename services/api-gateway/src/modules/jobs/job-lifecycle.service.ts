
import { pool } from "../../config/database.js";
import {
  canTransition,
  type JobStatus,
} from "./job-lifecycle.js";

export class JobNotFoundError extends Error {
  constructor() {
    super("Job not found");
    this.name = "JobNotFoundError";
  }
}

export class InvalidJobTransitionError extends Error {
  constructor(
    public readonly currentStatus: JobStatus,
    public readonly nextStatus: JobStatus
  ) {
    super(
      `Cannot transition job from ${currentStatus} to ${nextStatus}`
    );
    this.name = "InvalidJobTransitionError";
  }
}

export async function transitionJob(
  jobId: string,
  nextStatus: JobStatus
) {
  const client = await pool.connect();

  try {
    await client.query("BEGIN");

    const currentResult = await client.query<{
      status: JobStatus;
    }>(
      `
        SELECT status
        FROM jobs
        WHERE id = $1
        FOR UPDATE
      `,
      [jobId]
    );

    const currentJob = currentResult.rows[0];

    if (!currentJob) {
      throw new JobNotFoundError();
    }

    if (!canTransition(currentJob.status, nextStatus)) {
      throw new InvalidJobTransitionError(
        currentJob.status,
        nextStatus
      );
    }

    const updateResult = await client.query(
      `
        UPDATE jobs
        SET
          status = $1::varchar(30),
          updated_at = NOW(),
          completed_at = CASE
            WHEN $1::varchar(30) IN (
              'COMPLETED',
              'CANCELLED',
              'DEAD_LETTER'
            )
            THEN NOW()
            ELSE completed_at
          END
        WHERE id = $2
        RETURNING *
      `,
      [nextStatus, jobId]
    );

    await client.query("COMMIT");

    return updateResult.rows[0];
  } catch (error) {
    await client.query("ROLLBACK");
    throw error;
  } finally {
    client.release();
  }
}
