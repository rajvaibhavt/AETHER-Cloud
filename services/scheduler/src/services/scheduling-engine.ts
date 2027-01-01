
import { RoundRobinScheduler } from "../algorithms/round-robin.js";
import { LeastLoadedScheduler } from "../algorithms/least-loaded.js";
import { ResourceAwareScheduler } from "../algorithms/resource-aware.js";
import { PriorityBasedScheduler } from "../algorithms/priority-based.js";
import { WeightedScheduler } from "../algorithms/weighted.js";

import type { WorkerResource } from "../types/worker.types.js";
import type { SchedulableJob } from "../types/job.types.js";

export type SchedulingStrategy =
  | "ROUND_ROBIN"
  | "LEAST_LOADED"
  | "RESOURCE_AWARE"
  | "PRIORITY_BASED"
  | "WEIGHTED";

export interface SchedulingDecision {
  job: SchedulableJob;
  worker: WorkerResource;
  strategy: SchedulingStrategy;
}

export class SchedulingEngine {
  private roundRobin = new RoundRobinScheduler();
  private leastLoaded = new LeastLoadedScheduler();
  private resourceAware = new ResourceAwareScheduler();
  private priorityBased = new PriorityBasedScheduler();
  private weighted = new WeightedScheduler();

  schedule(
    strategy: SchedulingStrategy,
    workers: WorkerResource[],
    jobs: SchedulableJob[]
  ): SchedulingDecision | null {
    if (jobs.length === 0) {
      return null;
    }

    let selectedJob: SchedulableJob | undefined;
    let selectedWorker: WorkerResource | null = null;

    switch (strategy) {
      case "ROUND_ROBIN":
        selectedJob = jobs[0];
        if (selectedJob) {
          selectedWorker = this.roundRobin.selectWorker(
            workers,
            selectedJob
          );
        }
        break;

      case "LEAST_LOADED":
        selectedJob = jobs[0];
        if (selectedJob) {
          selectedWorker = this.leastLoaded.selectWorker(
            workers,
            selectedJob
          );
        }
        break;

      case "RESOURCE_AWARE":
        selectedJob = jobs[0];
        if (selectedJob) {
          selectedWorker = this.resourceAware.selectWorker(
            workers,
            selectedJob
          );
        }
        break;

      case "PRIORITY_BASED": {
        const result = this.priorityBased.selectWorker(workers, jobs);
        if (result) {
          selectedJob = result.job;
          selectedWorker = result.worker;
        }
        break;
      }

      case "WEIGHTED":
        selectedJob = jobs[0];
        if (selectedJob) {
          selectedWorker = this.weighted.selectWorker(
            workers,
            selectedJob
          );
        }
        break;
    }

    if (!selectedJob || !selectedWorker) {
      return null;
    }

    return {
      job: selectedJob,
      worker: selectedWorker,
      strategy
    };
  }
}
