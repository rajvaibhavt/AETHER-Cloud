
export interface JobResourceRequirements {
  requiredCpuCores: number;
  requiredMemoryMb: number;
}

export interface SchedulableJob {
  id: string;
  priority: number;
  resources: JobResourceRequirements;
  createdAt: Date;
}
