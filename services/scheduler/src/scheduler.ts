
import dotenv from "dotenv";
import path from "node:path";

dotenv.config({
  path: path.resolve(process.cwd(), "../../.env"),
});

const POLL_INTERVAL_MS = 2_000;
const BATCH_SIZE = 10;

async function startScheduler() {
  const { pool } = await import("./config/database.js");
  const { WeightedScheduler } = await import("./algorithms/weighted.js");
  const { createWorkerQueue } = await import("./queues/job.queue.js");
  const { redisConnection } = await import("./config/redis.js");

  type WorkerQueue = ReturnType<typeof createWorkerQueue>;

  const workerQueues = new Map<string, WorkerQueue>();

  // Tracks jobs already published by this scheduler process.
  const dispatchedJobs = new Map<string, string>();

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
    // Remove jobs that are no longer queued.
    if (dispatchedJobs.size > 0) {
      const dispatchedIds = Array.from(dispatchedJobs.keys());

      const statusResult = await pool.query(
        `
          SELECT id, status
          FROM jobs
          WHERE id = ANY($1::uuid[])
        `,
        [dispatchedIds]
      );

      const currentStatuses = new Map(
        statusResult.rows.map((row) => [row.id, row.status])
      );

      for (const jobId of dispatchedIds) {
        if (currentStatuses.get(jobId) !== "QUEUED") {
          dispatchedJobs.delete(jobId);
        }
      }
    }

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

    // Exclude jobs already published by this process.
    const dispatchedIds = Array.from(dispatchedJobs.keys());

    const jobResult = await pool.query(
      `
        SELECT
          id,
          priority,
          required_cpu_cores,
          required_memory_mb,
          created_at
        FROM jobs
        WHERE status = 'QUEUED'
          AND NOT (id = ANY($1::uuid[]))
        ORDER BY priority DESC, created_at ASC
        LIMIT $2
      `,
      [dispatchedIds, BATCH_SIZE]
    );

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
    console.log("Queued jobs available:", jobs.length);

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

      console.log("\nScheduling decision:");
      console.log("Job:", job.id);
      console.log("Worker:", selectedWorker.name);
      console.log("CPU required:", job.resources.requiredCpuCores);
      console.log("Memory required:", job.resources.requiredMemoryMb);

      let workerQueue = workerQueues.get(selectedWorker.id);

      if (!workerQueue) {
        workerQueue = createWorkerQueue(selectedWorker.id);
        workerQueues.set(selectedWorker.id, workerQueue);
      }

      try {
        await workerQueue.add(
          "execute-job",
          { jobId: job.id },
          {
            jobId: `aether-${job.id}`,
          }
        );

        dispatchedJobs.set(job.id, selectedWorker.id);

        // Reserve resources locally for the remaining jobs in this cycle.
        selectedWorker.availableCpuCores -=
          job.resources.requiredCpuCores;

        selectedWorker.availableMemoryMb -=
          job.resources.requiredMemoryMb;

        console.log("Dispatch status: PUBLISHED");
        console.log(`Queue: aether-worker-${selectedWorker.id}`);
        console.log(
          "Remaining CPU:",
          selectedWorker.availableCpuCores
        );
        console.log(
          "Remaining Memory:",
          selectedWorker.availableMemoryMb,
          "MB"
        );
      } catch (error) {
        console.error(
          `Failed to dispatch job ${job.id}:`,
          error
        );
      }
    }
  }

  try {
    console.log("\nAETHER DISTRIBUTED SCHEDULER STARTED");
    console.log(`Polling interval: ${POLL_INTERVAL_MS} ms`);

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
