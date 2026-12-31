
import { pool } from "../../config/database.js";
import { jobQueue } from "../queue/job.queue.js";

import type {
  CreateJobInput,
  GetJobsQuery,
} from "./job.schema.js";

// Create a new job in PostgreSQL and add it to BullMQ.
export async function createJob(input: CreateJobInput) {
  // Step 1: Save the job in PostgreSQL.
  const result = await pool.query(
    `
      INSERT INTO jobs (
        user_id,
        job_type,
        priority,
        payload,
        max_attempts,
        idempotency_key
      )
      VALUES ($1, $2, $3, $4::jsonb, $5, $6)
      RETURNING
        id,
        user_id,
        job_type,
        status,
        priority,
        payload,
        max_attempts,
        idempotency_key,
        created_at
    `,
    [
      input.user_id,
      input.job_type,
      input.priority,
      JSON.stringify(input.payload),
      input.max_attempts,
      input.idempotency_key ?? null,
    ]
  );

  const job = result.rows[0];

  if (!job) {
    throw new Error("Failed to create job in database");
  }

  // Step 2: Add the job to BullMQ.
  // Use the PostgreSQL max_attempts value for this job.
  await jobQueue.add(
    "execute-job",
    {
      jobId: job.id,
    },
    {
      jobId: job.id,

      attempts: job.max_attempts,

      backoff: {
        type: "exponential",
        delay: 2000,
      },

      removeOnComplete: 1000,
      removeOnFail: false,
    }
  );

  // Step 3: Return the created job.
  return job;
}

// Retrieve jobs with pagination and optional filters.
export async function getJobs(query: GetJobsQuery) {
  const { page, limit, status, job_type } = query;

  const offset = (page - 1) * limit;

  const conditions: string[] = [];
  const values: unknown[] = [];

  if (status) {
    values.push(status);
    conditions.push(`status = $${values.length}`);
  }

  if (job_type) {
    values.push(job_type);
    conditions.push(`job_type = $${values.length}`);
  }

  const whereClause = conditions.length
    ? `WHERE ${conditions.join(" AND ")}`
    : "";

  const countResult = await pool.query<{ total: string }>(
    `SELECT COUNT(*) AS total FROM jobs ${whereClause}`,
    values
  );

  const total = Number(countResult.rows[0]?.total ?? 0);

  const jobsResult = await pool.query(
    `
      SELECT
        id,
        user_id,
        job_type,
        status,
        priority,
        payload,
        max_attempts,
        created_at,
        updated_at,
        completed_at
      FROM jobs
      ${whereClause}
      ORDER BY created_at DESC, id DESC
      LIMIT $${values.length + 1}
      OFFSET $${values.length + 2}
    `,
    [...values, limit, offset]
  );

  return {
    jobs: jobsResult.rows,
    pagination: {
      page,
      limit,
      total,
      totalPages: Math.ceil(total / limit),
    },
  };
}

// Retrieve one job by its UUID.
export async function getJobById(id: string) {
  const result = await pool.query(
    `
      SELECT
        id,
        user_id,
        job_type,
        status,
        priority,
        payload,
        result,
        max_attempts,
        idempotency_key,
        created_at,
        updated_at,
        completed_at
      FROM jobs
      WHERE id = $1
      LIMIT 1
    `,
    [id]
  );

  return result.rows[0] ?? null;
}
