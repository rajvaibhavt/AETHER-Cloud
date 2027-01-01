
import type { WorkerResource } from "../types/worker.types.js";
import type { SchedulableJob } from "../types/job.types.js";

export class ResourceAwareScheduler {
  selectWorker(
    workers: WorkerResource[],
    job: SchedulableJob
  ): WorkerResource | null {
    const eligibleWorkers = workers.filter((worker) => {
      return (
        worker.status === "ONLINE" &&
        worker.totalCpuCores > 0 &&
        worker.totalMemoryMb > 0 &&
        worker.availableCpuCores >= job.resources.requiredCpuCores &&
        worker.availableMemoryMb >= job.resources.requiredMemoryMb &&
        worker.availableCpuCores <= worker.totalCpuCores &&
        worker.availableMemoryMb <= worker.totalMemoryMb
      );
    });

    if (eligibleWorkers.length === 0) {
      return null;
    }

    const scoredWorkers = eligibleWorkers.map((worker) => {
      const projectedCpuUsage =
        (worker.totalCpuCores -
          worker.availableCpuCores +
          job.resources.requiredCpuCores) /
        worker.totalCpuCores;

      const projectedMemoryUsage =
        (worker.totalMemoryMb -
          worker.availableMemoryMb +
          job.resources.requiredMemoryMb) /
        worker.totalMemoryMb;

      const score =
        (projectedCpuUsage + projectedMemoryUsage) / 2;

      return {
        worker,
        score
      };
    });

    scoredWorkers.sort((a, b) => {
      const scoreDifference = a.score - b.score;

      if (scoreDifference !== 0) {
        return scoreDifference;
      }

      const jobDifference =
        a.worker.runningJobs - b.worker.runningJobs;

      if (jobDifference !== 0) {
        return jobDifference;
      }

      return a.worker.id.localeCompare(b.worker.id);
    });

    return scoredWorkers[0]?.worker ?? null;
  }
}
