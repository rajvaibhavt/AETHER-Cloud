
import { z } from "zod";

export const createJobSchema = z.object({
  user_id: z.string().uuid(),

  job_type: z
    .string()
    .trim()
    .min(1, "Job type is required")
    .max(100, "Job type cannot exceed 100 characters"),

  priority: z
    .number()
    .int()
    .min(1)
    .max(10)
    .default(5),

  payload: z.record(z.string(), z.unknown()),

  max_attempts: z
    .number()
    .int()
    .min(1)
    .max(10)
    .default(3),

  idempotency_key: z
    .string()
    .trim()
    .min(1)
    .max(255)
    .optional(),
});

export type CreateJobInput = z.infer<typeof createJobSchema>;

export const getJobsQuerySchema = z.object({
  page: z.coerce.number().int().min(1).default(1),

  limit: z.coerce.number().int().min(1).max(100).default(20),

  status: z
    .enum([
      "QUEUED",
      "SCHEDULED",
      "RUNNING",
      "COMPLETED",
      "FAILED",
      "RETRY_WAIT",
      "DEAD_LETTER",
      "CANCEL_REQUESTED",
      "CANCELLED",
    ])
    .optional(),

  job_type: z.string().trim().min(1).max(100).optional(),
});

export const jobIdSchema = z.object({
  id: z.string().uuid(),
});

export type GetJobsQuery = z.infer<typeof getJobsQuerySchema>;

export const transitionJobSchema = z.object({
  next_status: z.enum([
    "QUEUED",
    "SCHEDULED",
    "RUNNING",
    "COMPLETED",
    "FAILED",
    "RETRY_WAIT",
    "DEAD_LETTER",
    "CANCEL_REQUESTED",
    "CANCELLED",
  ]),
});
