
import {
  SchedulingEngine,
  type SchedulingStrategy
} from "./services/scheduling-engine.js";

import type { WorkerResource } from "./types/worker.types.js";
import type { SchedulableJob } from "./types/job.types.js";

const workers: WorkerResource[] = [
  {
    id: "worker-01",
    name: "Worker A",
    status: "ONLINE",
    totalCpuCores: 8,
    availableCpuCores: 2,
    totalMemoryMb: 16384,
    availableMemoryMb: 4096,
    runningJobs: 5,
    lastHeartbeat: new Date()
  },
  {
    id: "worker-02",
    name: "Worker B",
    status: "ONLINE",
    totalCpuCores: 8,
    availableCpuCores: 6,
    totalMemoryMb: 16384,
    availableMemoryMb: 12288,
    runningJobs: 1,
    lastHeartbeat: new Date()
  },
  {
    id: "worker-03",
    name: "Worker C",
    status: "ONLINE",
    totalCpuCores: 16,
    availableCpuCores: 8,
    totalMemoryMb: 32768,
    availableMemoryMb: 8192,
    runningJobs: 3,
    lastHeartbeat: new Date()
  }
];

const jobs: SchedulableJob[] = [
  {
    id: "job-001",
    priority: 3,
    resources: {
      requiredCpuCores: 2,
      requiredMemoryMb: 2048
    },
    createdAt: new Date("2026-12-31T10:00:00Z")
  },
  {
    id: "job-002",
    priority: 9,
    resources: {
      requiredCpuCores: 4,
      requiredMemoryMb: 4096
    },
    createdAt: new Date("2026-12-31T10:05:00Z")
  },
  {
    id: "job-003",
    priority: 5,
    resources: {
      requiredCpuCores: 2,
      requiredMemoryMb: 2048
    },
    createdAt: new Date("2026-12-31T10:10:00Z")
  }
];

const engine = new SchedulingEngine();

const strategies: SchedulingStrategy[] = [
  "ROUND_ROBIN",
  "LEAST_LOADED",
  "RESOURCE_AWARE",
  "PRIORITY_BASED",
  "WEIGHTED"
];

console.log("\nAETHER DISTRIBUTED SCHEDULING ENGINE\n");

for (const strategy of strategies) {
  const decision = engine.schedule(strategy, workers, jobs);

  if (decision) {
    console.log(`Strategy: ${decision.strategy}`);
    console.log(`Selected Job: ${decision.job.id}`);
    console.log(`Selected Worker: ${decision.worker.name}`);
    console.log("--------------------------------");
  } else {
    console.log(`Strategy: ${strategy}`);
    console.log("No scheduling decision available.");
    console.log("--------------------------------");
  }
}
