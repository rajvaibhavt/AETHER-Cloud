
export const JOB_TRANSITIONS = {
  QUEUED: ["SCHEDULED", "CANCELLED"],

  SCHEDULED: ["RUNNING", "QUEUED", "CANCELLED"],

  RUNNING: ["COMPLETED", "FAILED", "CANCEL_REQUESTED"],

  FAILED: ["RETRY_WAIT", "DEAD_LETTER"],

  RETRY_WAIT: ["QUEUED", "DEAD_LETTER"],

  CANCEL_REQUESTED: ["CANCELLED"],

  COMPLETED: [],

  CANCELLED: [],

  DEAD_LETTER: [],
} as const;

export type JobStatus = keyof typeof JOB_TRANSITIONS;

export function canTransition(
  currentStatus: JobStatus,
  nextStatus: JobStatus
): boolean {
  return JOB_TRANSITIONS[currentStatus].includes(
    nextStatus as never
  );
}
