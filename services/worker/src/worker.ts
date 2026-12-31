
import dotenv from "dotenv";
import { resolve } from "node:path";
import { hostname, cpus, totalmem } from "node:os";
import { randomUUID } from "node:crypto";
import type { Job } from "bullmq";

interface QueueJobData {
  jobId: string;
}

interface DatabaseJob {
  id: string;
  job_type: string;
  payload: unknown;
  status: string;
  max_attempts: number;
  lease_expires_at: Date | null;
}

interface ClaimedJob {
  databaseJob: DatabaseJob;
  attemptId: string;
  attemptNumber: number;
  leaseToken: string;
}

const LEASE_DURATION_SECONDS = 60;
const LEASE_RENEWAL_INTERVAL_MS = 15_000;

async function startWorker() {
  dotenv.config({
    path: resolve(process.cwd(), "../../.env"),
  });

  const [
    { Worker },
    { pool },
    { redisConnection },
    { processDataAnalysis },
    { startRecoveryService },
    { startOutboxDispatcher },
  ] = await Promise.all([
    import("bullmq"),
    import("./config/database.js"),
    import("./config/redis.js"),
    import("./processors/data-analysis.processor.js"),
    import("./recovery/recovery.service.js"),
    import("./recovery/outbox.dispatcher.js"),
  ]);

  console.log("Starting AETHER Worker...");

  // Register worker in PostgreSQL.
  const workerName = `${hostname()}-${process.pid}`;
  const cpuCapacity = cpus().length;
  const memoryCapacity = Math.floor(totalmem() / (1024 * 1024));

  const registration = await pool.query<{ id: string }>(
    `
      INSERT INTO workers (
        name,
        status,
        cpu_capacity,
        memory_capacity,
        last_heartbeat,
        updated_at
      )
      VALUES ($1, 'ONLINE', $2, $3, NOW(), NOW())
      RETURNING id
    `,
    [workerName, cpuCapacity, memoryCapacity]
  );

  const workerId = registration.rows[0]?.id;

  if (!workerId) {
    throw new Error("Worker registration failed");
  }

  console.log(`Worker registered: ${workerId}`);
  console.log(`Worker name: ${workerName}`);

  // Worker heartbeat.
  const heartbeatInterval = setInterval(async () => {
    try {
      await pool.query(
        `
          UPDATE workers
          SET last_heartbeat = NOW(),
              status = 'ONLINE',
              updated_at = NOW()
          WHERE id = $1
        `,
        [workerId]
      );
    } catch (error) {
      console.error("Worker heartbeat failed:", error);
    }
  }, 10_000);

  // Atomically claim a job and create its attempt.
  async function claimJob(jobId: string): Promise<ClaimedJob | null> {
    const client = await pool.connect();

    try {
      await client.query("BEGIN");

      const lockedResult = await client.query<DatabaseJob>(
        `
          SELECT
            id,
            job_type,
            payload,
            status,
            max_attempts,
            lease_expires_at
          FROM jobs
          WHERE id = $1
          FOR UPDATE
        `,
        [jobId]
      );

      const currentJob = lockedResult.rows[0];

      if (!currentJob) {
        throw new Error(`Job not found: ${jobId}`);
      }

      if (
        currentJob.status === "RUNNING" &&
        currentJob.lease_expires_at !== null &&
        new Date(currentJob.lease_expires_at).getTime() > Date.now()
      ) {
        console.log(`Job ${jobId} already has an active lease`);
        await client.query("COMMIT");
        return null;
      }

      const isRecoverable =
        currentJob.status === "RUNNING" &&
        currentJob.lease_expires_at !== null;

      const isNewAttempt =
        currentJob.status === "QUEUED" ||
        currentJob.status === "RETRY_WAIT";

      if (!isRecoverable && !isNewAttempt) {
        console.log(
          `Job ${jobId} cannot execute from status ${currentJob.status}`
        );
        await client.query("COMMIT");
        return null;
      }

      if (isRecoverable) {
        await client.query(
          `
            UPDATE job_attempts
            SET status = 'FAILED',
                completed_at = NOW(),
                error_message = 'Worker lease expired'
            WHERE job_id = $1
              AND status = 'RUNNING'
          `,
          [jobId]
        );
      }

      const attemptsResult = await client.query<{ attempt_count: number }>(
        `
          SELECT COUNT(*)::int AS attempt_count
          FROM job_attempts
          WHERE job_id = $1
        `,
        [jobId]
      );

      const previousAttempts =
        attemptsResult.rows[0]?.attempt_count ?? 0;

      if (previousAttempts >= currentJob.max_attempts) {
        await client.query(
          `
            UPDATE jobs
            SET status = 'DEAD_LETTER',
                lease_owner = NULL,
                lease_expires_at = NULL,
                lease_token = NULL,
                completed_at = NOW(),
                updated_at = NOW()
            WHERE id = $1
          `,
          [jobId]
        );

        await client.query("COMMIT");

        console.error(`Job ${jobId} exhausted its attempts`);
        return null;
      }

      const attemptNumber = previousAttempts + 1;
      const leaseToken = randomUUID();

      await client.query(
        `
          UPDATE jobs
          SET status = 'RUNNING',
              lease_owner = $2,
              lease_expires_at =
                NOW() + ($3 * INTERVAL '1 second'),
              lease_token = $4,
              updated_at = NOW()
          WHERE id = $1
        `,
        [
          jobId,
          workerId,
          LEASE_DURATION_SECONDS,
          leaseToken,
        ]
      );

      const attemptResult = await client.query<{ id: string }>(
        `
          INSERT INTO job_attempts (
            job_id,
            worker_id,
            attempt_number,
            status,
            started_at
          )
          VALUES ($1, $2, $3, 'RUNNING', NOW())
          RETURNING id
        `,
        [jobId, workerId, attemptNumber]
      );

      const attempt = attemptResult.rows[0];

      if (!attempt) {
        throw new Error("Could not create job attempt");
      }

      await client.query("COMMIT");

      return {
        databaseJob: currentJob,
        attemptId: attempt.id,
        attemptNumber,
        leaseToken,
      };
    } catch (error) {
      await client.query("ROLLBACK");
      throw error;
    } finally {
      client.release();
    }
  }

  // Renew ownership while processing.
  async function renewLease(
    jobId: string,
    leaseToken: string
  ): Promise<boolean> {
    const result = await pool.query(
      `
        UPDATE jobs
        SET lease_expires_at =
              NOW() + ($4 * INTERVAL '1 second'),
            updated_at = NOW()
        WHERE id = $1
          AND lease_owner = $2
          AND lease_token = $3
          AND status = 'RUNNING'
          AND lease_expires_at > NOW()
      `,
      [
        jobId,
        workerId,
        leaseToken,
        LEASE_DURATION_SECONDS,
      ]
    );

    return result.rowCount === 1;
  }

  async function processJob(job: Job<QueueJobData>) {
    const { jobId } = job.data;

    console.log(`Received job: ${jobId}`);

    const claim = await claimJob(jobId);

    if (!claim) {
      return { skipped: true };
    }

    const {
      databaseJob,
      attemptId,
      attemptNumber,
      leaseToken,
    } = claim;

    console.log(`Attempt number: ${attemptNumber}`);
    console.log(`Lease acquired for job: ${jobId}`);

    let leaseLost = false;
    let renewing = false;

    const leaseInterval = setInterval(async () => {
      if (renewing || leaseLost) return;

      renewing = true;

      try {
        const renewed = await renewLease(jobId, leaseToken);

        if (!renewed) {
          leaseLost = true;
          console.error(`Lease ownership lost: ${jobId}`);
        }
      } catch (error) {
        console.error(`Lease renewal failed: ${jobId}`, error);
      } finally {
        renewing = false;
      }
    }, LEASE_RENEWAL_INTERVAL_MS);

    try {
      let output: unknown;

      switch (databaseJob.job_type) {
        case "DATA_ANALYSIS":
          output = await processDataAnalysis(
            databaseJob.payload as Parameters<
              typeof processDataAnalysis
            >[0]
          );
          break;

        default:
          throw new Error(
            `Unsupported job type: ${databaseJob.job_type}`
          );
      }

      if (leaseLost) {
        throw new Error(`Lease lost before completing job ${jobId}`);
      }

      const leaseStillValid = await renewLease(jobId, leaseToken);

      if (!leaseStillValid) {
        leaseLost = true;
        throw new Error(`Lease expired before completing job ${jobId}`);
      }

      const completionClient = await pool.connect();

      try {
        await completionClient.query("BEGIN");

        const completion = await completionClient.query(
          `
            UPDATE jobs
            SET status = 'COMPLETED',
                result = $1::jsonb,
                completed_at = NOW(),
                lease_owner = NULL,
                lease_expires_at = NULL,
                lease_token = NULL,
                updated_at = NOW()
            WHERE id = $2
              AND status = 'RUNNING'
              AND lease_owner = $3
              AND lease_token = $4
              AND lease_expires_at > NOW()
          `,
          [
            JSON.stringify(output),
            jobId,
            workerId,
            leaseToken,
          ]
        );

        if (completion.rowCount !== 1) {
          throw new Error(
            `Job ${jobId} completion rejected: invalid lease`
          );
        }

        await completionClient.query(
          `
            UPDATE job_attempts
            SET status = 'COMPLETED',
                completed_at = NOW(),
                error_message = NULL
            WHERE id = $1
              AND status = 'RUNNING'
          `,
          [attemptId]
        );

        await completionClient.query("COMMIT");
      } catch (error) {
        await completionClient.query("ROLLBACK");
        throw error;
      } finally {
        completionClient.release();
      }

      console.log(`Job completed: ${jobId}`, output);

      return output;
    } catch (error) {
      const errorMessage =
        error instanceof Error ? error.message : String(error);

      const retryAvailable =
        attemptNumber < databaseJob.max_attempts;

      const failureClient = await pool.connect();

      try {
        await failureClient.query("BEGIN");

        const failureUpdate = await failureClient.query(
          `
            UPDATE jobs
            SET status = $1,
                lease_owner = NULL,
                lease_expires_at = NULL,
                lease_token = NULL,
                completed_at = CASE
                  WHEN $1 = 'DEAD_LETTER' THEN NOW()
                  ELSE NULL
                END,
                updated_at = NOW()
            WHERE id = $2
              AND status = 'RUNNING'
              AND lease_owner = $3
              AND lease_token = $4
          `,
          [
            retryAvailable ? "RETRY_WAIT" : "DEAD_LETTER",
            jobId,
            workerId,
            leaseToken,
          ]
        );

        if (failureUpdate.rowCount === 1) {
          await failureClient.query(
            `
              UPDATE job_attempts
              SET status = 'FAILED',
                  completed_at = NOW(),
                  error_message = $1
              WHERE id = $2
                AND status = 'RUNNING'
            `,
            [errorMessage, attemptId]
          );

          console.log(
            retryAvailable
              ? `Job ${jobId} will be retried`
              : `Job ${jobId} exhausted its retries`
          );
        } else {
          console.error(
            `Job ${jobId} failure state not updated: lease ownership changed`
          );
        }

        await failureClient.query("COMMIT");
      } catch (databaseError) {
        await failureClient.query("ROLLBACK");
        console.error("Failed to update job failure state:", databaseError);
      } finally {
        failureClient.release();
      }

      throw error;
    } finally {
      clearInterval(leaseInterval);
    }
  }

  const worker = new Worker<QueueJobData>(
    "aether-job-queue",
    processJob,
    {
      connection: redisConnection,
      concurrency: 2,
      lockDuration: 90_000,
      stalledInterval: 30_000,
      maxStalledCount: 5,
    }
  );

  // Start background services.
  const recoveryInterval = startRecoveryService();
  const outboxInterval = startOutboxDispatcher();

  worker.on("ready", () => {
    console.log("AETHER Worker is ready and listening for jobs");
  });

  worker.on("completed", (job) => {
    console.log(`BullMQ completed job: ${job.id}`);
  });

  worker.on("failed", (job, error) => {
    console.error(`BullMQ failed job: ${job?.id}`, error);
  });

  worker.on("error", (error) => {
    console.error("Worker error:", error);
  });

  let shuttingDown = false;

  async function shutdown() {
    if (shuttingDown) return;
    shuttingDown = true;

    console.log("Shutting down AETHER Worker...");

    clearInterval(heartbeatInterval);
    clearInterval(recoveryInterval);
    clearInterval(outboxInterval);

    try {
      await worker.close();

      await pool.query(
        `
          UPDATE workers
          SET status = 'OFFLINE',
              updated_at = NOW()
          WHERE id = $1
        `,
        [workerId]
      );

      await pool.end();
      await redisConnection.quit();

      console.log("AETHER Worker stopped");
    } catch (error) {
      console.error("Worker shutdown error:", error);
      process.exitCode = 1;
    }
  }

  process.on("SIGINT", shutdown);
  process.on("SIGTERM", shutdown);
}

startWorker().catch((error) => {
  console.error("Failed to start AETHER Worker:", error);
  process.exitCode = 1;
});
