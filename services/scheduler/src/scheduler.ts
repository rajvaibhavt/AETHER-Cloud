
import dotenv from "dotenv";
import path from "node:path";

dotenv.config({
  path: path.resolve(process.cwd(), "../../.env"),
});

const POLL_INTERVAL_MS = 2_000;
const BATCH_SIZE = 10;
const DISPATCH_LEASE_SECONDS = 60;
const DISPATCH_RENEWAL_INTERVAL_MS = 15_000;

async function startScheduler() {
  // Load database-dependent modules after environment configuration.
  const { pool } = await import("./config/database.js");

  const {
    claimJobDispatch,
    renewDispatchClaim,
    markDispatchPublished,
  } = await import("./repositories/job.repository.js");

  const { WeightedScheduler } = await import("./algorithms/weighted.js");
  const { createWorkerQueue } = await import("./queues/job.queue.js");
  const { redisConnection } = await import("./config/redis.js");

  type WorkerQueue = ReturnType<typeof createWorkerQueue>;

  const workerQueues = new Map<string, WorkerQueue>();

  let shuttingDown = false;

  const sleep = (ms: number) =>
    new Promise<void>((resolve) => setTimeout(resolve, ms));

  const shutdown = () => {
    if (shuttingDown) return;

    console.log("\nScheduler shutdown requested.");
    shuttingDown = true;
  };

  process.on("SIGINT", shutdown);
  process.on("SIGTERM", shutdown);

  async function runSchedulingCycle() {
    // Fetch online workers and active resource reservations.
    const workerResult = await pool.query(`
      SELECT
        w.id,
        w.name,
        w.status,
        w.cpu_capacity,
        w.memory_capacity,
        w.last_heartbeat,
        COALESCE(r.reserved_cpu, 0) AS reserved_cpu,
        COALESCE(r.reserved_memory_mb, 0) AS reserved_memory_mb
      FROM workers w
      LEFT JOIN (
        SELECT
          worker_id,
          SUM(reserved_cpu) AS reserved_cpu,
          SUM(reserved_memory_mb) AS reserved_memory_mb
        FROM worker_resource_reservations
        WHERE status = 'ACTIVE'
        GROUP BY worker_id
      ) r ON r.worker_id = w.id
      WHERE w.status = 'ONLINE'
        AND w.last_heartbeat >= NOW() - INTERVAL '30 seconds'
      ORDER BY w.name
    `);

    // Select queued jobs without a dispatch record
    // or with an expired CLAIMED dispatch lease.
    const jobResult = await pool.query(`
      SELECT
        j.id,
        j.priority,
        j.required_cpu_cores,
        j.required_memory_mb,
        j.created_at
      FROM jobs j
      LEFT JOIN job_dispatches d
        ON d.job_id = j.id
      WHERE j.status = 'QUEUED'
        AND (
          d.job_id IS NULL
          OR (
            d.status = 'CLAIMED'
            AND d.lease_expires_at <= NOW()
          )
        )
      ORDER BY j.priority DESC, j.created_at ASC
      LIMIT ${BATCH_SIZE}
    `);

    // Calculate worker resource availability.
    const workers = workerResult.rows.map((worker) => {
      const totalCpuCores = Number(worker.cpu_capacity);
      const totalMemoryMb = Number(worker.memory_capacity);

      const reservedCpuCores = Number(worker.reserved_cpu);
      const reservedMemoryMb = Number(worker.reserved_memory_mb);

      return {
        id: worker.id,
        name: worker.name,
        status: "ONLINE" as const,
        totalCpuCores,
        availableCpuCores: Math.max(
          0,
          totalCpuCores - reservedCpuCores
        ),
        totalMemoryMb,
        availableMemoryMb: Math.max(
          0,
          totalMemoryMb - reservedMemoryMb
        ),
        runningJobs: 0,
        lastHeartbeat: new Date(worker.last_heartbeat),
      };
    });

    // Convert database jobs into scheduler jobs.
    const jobs = jobResult.rows.map((job) => ({
      id: job.id,
      priority: Number(job.priority),
      resources: {
        requiredCpuCores: Number(job.required_cpu_cores),
        requiredMemoryMb: Number(job.required_memory_mb),
      },
      createdAt: new Date(job.created_at),
    }));

    console.log("\n--- Scheduling Cycle ---");
    console.log("Online workers:", workers.length);
    console.log("Eligible queued jobs:", jobs.length);

    if (workers.length === 0 || jobs.length === 0) {
      return;
    }

    const scheduler = new WeightedScheduler();

    for (const job of jobs) {
      const selectedWorker = scheduler.selectWorker(workers, job);

      if (!selectedWorker) {
        console.log(`No eligible worker for job: ${job.id}`);
        continue;
      }

      if (
        selectedWorker.availableCpuCores <
          job.resources.requiredCpuCores ||
        selectedWorker.availableMemoryMb <
          job.resources.requiredMemoryMb
      ) {
        console.log(
          `Insufficient resources on worker ${selectedWorker.name} for job ${job.id}`
        );
        continue;
      }

      console.log("\nScheduling decision:");
      console.log("Job:", job.id);
      console.log("Worker:", selectedWorker.name);
      console.log("CPU required:", job.resources.requiredCpuCores);
      console.log("Memory required:", job.resources.requiredMemoryMb);

      // Acquire persistent dispatch ownership atomically.
      const dispatch = await claimJobDispatch(
        job.id,
        selectedWorker.id,
        DISPATCH_LEASE_SECONDS
      );

      if (!dispatch) {
        console.log(
          `Dispatch ownership unavailable for job: ${job.id}`
        );
        continue;
      }

      // Use the worker assignment returned by PostgreSQL.
      const dispatchWorker = workers.find(
        (worker) => worker.id === dispatch.worker_id
      );

      if (!dispatchWorker) {
        console.log(
          `Assigned worker is no longer available for job: ${job.id}`
        );

        // Let the claim expire. Do not publish to an unavailable worker.
        continue;
      }

      let leaseLost = false;
      let renewalInFlight: Promise<void> | null = null;

      // Keep the dispatch lease alive during publication.
      const renewalTimer = setInterval(() => {
        if (renewalInFlight || leaseLost) {
          return;
        }

        renewalInFlight = (async () => {
          try {
            const renewed = await renewDispatchClaim(
              job.id,
              dispatch.dispatch_token,
              DISPATCH_LEASE_SECONDS
            );

            if (!renewed) {
              leaseLost = true;

              console.error(
                `Dispatch lease lost for job ${job.id}`
              );
            } else {
              console.log(
                `Dispatch lease renewed for job ${job.id}`
              );
            }
          } catch (error) {
            console.error(
              `Dispatch lease renewal failed for job ${job.id}:`,
              error
            );
          } finally {
            renewalInFlight = null;
          }
        })();
      }, DISPATCH_RENEWAL_INTERVAL_MS);

      try {
        let workerQueue = workerQueues.get(dispatch.worker_id);

        if (!workerQueue) {
          workerQueue = createWorkerQueue(dispatch.worker_id);
          workerQueues.set(dispatch.worker_id, workerQueue);
        }

        // Deterministic job ID helps deduplicate same-queue retries.
        await workerQueue.add(
          "execute-job",
          { jobId: job.id },
          {
            jobId: `aether-${job.id}`,
          }
        );

        if (leaseLost) {
          console.error(
            `BullMQ accepted job ${job.id}, but dispatch ownership was lost.`
          );
          continue;
        }

        // Confirm publication using the current ownership token.
        const published = await markDispatchPublished(
          job.id,
          dispatch.dispatch_token
        );

        if (!published) {
          console.error(
            `BullMQ accepted job ${job.id}, but dispatch ownership could not be confirmed.`
          );
          continue;
        }

        // Account for this dispatch in the current scheduling batch.
        dispatchWorker.availableCpuCores -=
          job.resources.requiredCpuCores;

        dispatchWorker.availableMemoryMb -=
          job.resources.requiredMemoryMb;

        console.log("Dispatch status: PUBLISHED");
        console.log(`Queue: aether-worker-${dispatch.worker_id}`);

        console.log(
          "Remaining CPU:",
          dispatchWorker.availableCpuCores
        );

        console.log(
          "Remaining Memory:",
          dispatchWorker.availableMemoryMb,
          "MB"
        );
      } catch (error) {
        console.error(
          `Dispatch publication outcome is uncertain for job ${job.id}:`,
          error
        );

        // Do not delete an ambiguous claim.
        // Redis may have accepted the job even if the response was lost.
        // Let the claim expire for future recovery.
      } finally {
        clearInterval(renewalTimer);

        // Wait for an ongoing renewal before leaving this dispatch.
        if (renewalInFlight) {
          await renewalInFlight;
        }
      }
    }
  }

  try {
    console.log("\nAETHER DISTRIBUTED SCHEDULER STARTED");
    console.log(`Polling interval: ${POLL_INTERVAL_MS} ms`);
    console.log(`Dispatch lease: ${DISPATCH_LEASE_SECONDS} seconds`);
    console.log(
      `Dispatch renewal interval: ${DISPATCH_RENEWAL_INTERVAL_MS} ms`
    );

    while (!shuttingDown) {
      try {
        await runSchedulingCycle();
      } catch (error) {
        console.error("Scheduling cycle failed:", error);
      }

      if (!shuttingDown) {
        await sleep(POLL_INTERVAL_MS);
      }
    }
  } finally {
    console.log("\nClosing scheduler connections...");

    await Promise.all(
      Array.from(workerQueues.values()).map((queue) =>
        queue.close()
      )
    );

    await pool.end();
    await redisConnection.quit();

    console.log("Scheduler stopped.");
  }
}

void startScheduler().catch((error) => {
  console.error("Fatal scheduler error:", error);
  process.exitCode = 1;
});
