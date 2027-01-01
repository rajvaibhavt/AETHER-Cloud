
import { z } from "zod";

// Create job validation schema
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

  // CPU and memory requirements
  resources: z
    .object({
      required_cpu_cores: z
        .number()
        .int()
        .min(1)
        .default(1),

      required_memory_mb: z
        .number()
        .int()
        .min(1)
        .default(512),
    })
    .default({
      required_cpu_cores: 1,
      required_memory_mb: 512,
    }),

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

// Get jobs validation schema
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

// Job status transition validation schema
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
