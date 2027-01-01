
import type { WorkerResource } from "../types/worker.types.js";
import type { SchedulableJob } from "../types/job.types.js";

export class PriorityBasedScheduler {
  selectWorker(
    workers: WorkerResource[],
    jobs: SchedulableJob[]
  ): {
    job: SchedulableJob;
    worker: WorkerResource;
  } | null {
    const sortedJobs = [...jobs].sort((a, b) => {
      if (a.priority !== b.priority) {
        return b.priority - a.priority;
      }

      return a.createdAt.getTime() - b.createdAt.getTime();
    });

    for (const job of sortedJobs) {
      const eligibleWorkers = workers.filter((worker) => {
        return (
          worker.status === "ONLINE" &&
          worker.availableCpuCores >= job.resources.requiredCpuCores &&
          worker.availableMemoryMb >= job.resources.requiredMemoryMb
        );
      });

      if (eligibleWorkers.length === 0) {
        continue;
      }

      eligibleWorkers.sort((a, b) => {
        if (a.runningJobs !== b.runningJobs) {
          return a.runningJobs - b.runningJobs;
        }

        return a.id.localeCompare(b.id);
      });

      const selectedWorker = eligibleWorkers[0];

      if (selectedWorker) {
        return {
          job,
          worker: selectedWorker
        };
      }
    }

    return null;
  }
}
