
import { pool } from "../config/database.js";

export interface ClaimedJob {
  id: string;
  priority: number;
  required_cpu_cores: number;
  required_memory_mb: number;
  created_at: Date;
}

export async function claimQueuedJobs(
  batchSize: number = 10
): Promise<ClaimedJob[]> {
  const client = await pool.connect();

  try {
    await client.query("BEGIN");

    const result = await client.query<ClaimedJob>(
      `
        SELECT
          id,
          priority,
          required_cpu_cores,
          required_memory_mb,
          created_at
        FROM jobs
        WHERE status = 'QUEUED'
        ORDER BY priority DESC, created_at ASC
        LIMIT $1
        FOR UPDATE SKIP LOCKED
      `,
      [batchSize]
    );

    if (result.rows.length === 0) {
      await client.query("COMMIT");
      return [];
    }

    const jobIds = result.rows.map((job) => job.id);

    await client.query(
      `
        UPDATE jobs
        SET
          status = 'SCHEDULING',
          updated_at = NOW()
        WHERE id = ANY($1::uuid[])
      `,
      [jobIds]
    );

    await client.query("COMMIT");

    return result.rows;
  } catch (error) {
    await client.query("ROLLBACK");
    throw error;
  } finally {
    client.release();
  }
}
