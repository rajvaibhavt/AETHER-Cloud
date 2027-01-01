
import type { WorkerResource } from "../types/worker.types.js";
import type { SchedulableJob } from "../types/job.types.js";

export class WeightedScheduler {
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
        worker.availableMemoryMb >= job.resources.requiredMemoryMb
      );
    });

    if (eligibleWorkers.length === 0) {
      return null;
    }

    const scoredWorkers = eligibleWorkers.map((worker) => {
      const cpuUsage =
        (worker.totalCpuCores - worker.availableCpuCores) /
        worker.totalCpuCores;

      const memoryUsage =
        (worker.totalMemoryMb - worker.availableMemoryMb) /
        worker.totalMemoryMb;

      const jobLoad = worker.runningJobs / 10;

      const priorityWeight = job.priority / 10;

      const score =
        (cpuUsage * 0.35) +
        (memoryUsage * 0.35) +
        (jobLoad * 0.20) -
        (priorityWeight * 0.10);

      return {
        worker,
        score
      };
    });

    scoredWorkers.sort((a, b) => {
      if (a.score !== b.score) {
        return a.score - b.score;
      }

      return a.worker.id.localeCompare(b.worker.id);
    });

    return scoredWorkers[0]?.worker ?? null;
  }
}
