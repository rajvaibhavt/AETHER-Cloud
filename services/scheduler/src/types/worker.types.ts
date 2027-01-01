
export type WorkerStatus = "ONLINE" | "OFFLINE" | "BUSY";

export interface WorkerResource {
  id: string;
  name: string;

  status: WorkerStatus;

  totalCpuCores: number;
  availableCpuCores: number;

  totalMemoryMb: number;
  availableMemoryMb: number;

  runningJobs: number;

  lastHeartbeat: Date;
}
