
import type { WorkerResource } from "../types/worker.types.js";
import type { SchedulableJob } from "../types/job.types.js";

export class LeastLoadedScheduler {
  selectWorker(
    workers: WorkerResource[],
    job: SchedulableJob
  ): WorkerResource | null {

    // Filter workers based on availability and resources.
    const eligibleWorkers = workers.filter((worker) => {
      return (
        worker.status === "ONLINE" &&
        worker.availableCpuCores >= job.resources.requiredCpuCores &&
        worker.availableMemoryMb >= job.resources.requiredMemoryMb
      );
    });

    // Return null if no worker can execute the job.
    if (eligibleWorkers.length === 0) {
      return null;
    }

    // Sort by running jobs, then CPU utilization.
    eligibleWorkers.sort((a, b) => {
      const jobDifference = a.runningJobs - b.runningJobs;

      if (jobDifference !== 0) {
        return jobDifference;
      }

      const aCpuUsage =
        (a.totalCpuCores - a.availableCpuCores) / a.totalCpuCores;

      const bCpuUsage =
        (b.totalCpuCores - b.availableCpuCores) / b.totalCpuCores;

      return aCpuUsage - bCpuUsage;
    });

    // Return the worker with the lowest workload.
    return eligibleWorkers[0] ?? null;
  }
}
