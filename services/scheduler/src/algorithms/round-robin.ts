
import type { WorkerResource } from "../types/worker.types.js";
import type { SchedulableJob } from "../types/job.types.js";

export class RoundRobinScheduler {
  private currentIndex = 0;

  selectWorker(
    workers: WorkerResource[],
    job: SchedulableJob
  ): WorkerResource | null {

    // Keep only online workers with sufficient resources.
    const eligibleWorkers = workers
      .filter((worker) => {
        return (
          worker.status === "ONLINE" &&
          worker.availableCpuCores >= job.resources.requiredCpuCores &&
          worker.availableMemoryMb >= job.resources.requiredMemoryMb
        );
      })
      .sort((a, b) => a.id.localeCompare(b.id));

    // No suitable worker available.
    if (eligibleWorkers.length === 0) {
      return null;
    }

    // Select the next worker in rotation.
    const selectedWorker =
      eligibleWorkers[this.currentIndex % eligibleWorkers.length];

    // Move to the next worker for the next scheduling decision.
    this.currentIndex =
      (this.currentIndex + 1) % eligibleWorkers.length;

    return selectedWorker ?? null;
  }
}
