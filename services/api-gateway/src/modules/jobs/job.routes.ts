
import type { FastifyInstance } from "fastify";

import {
  createJobSchema,
  getJobsQuerySchema,
  jobIdSchema,
} from "./job.schema.js";

import {
  createJob,
  getJobs,
  getJobById,
} from "./job.service.js";

export async function jobRoutes(app: FastifyInstance) {

  // Create a new job
  app.post("/api/v1/jobs", async (request, reply) => {
    const validation = createJobSchema.safeParse(request.body);

    if (!validation.success) {
      return reply.code(400).send({
        success: false,
        message: "Invalid job request",
        errors: validation.error.issues,
      });
    }

    try {
      const job = await createJob(validation.data);

      return reply.code(201).send({
        success: true,
        message: "Job created successfully",
        data: job,
      });
    } catch (error) {
      request.log.error(error);

      return reply.code(500).send({
        success: false,
        message: "Unable to create job",
      });
    }
  });

  // Retrieve jobs with pagination and filters
  app.get("/api/v1/jobs", async (request, reply) => {
    const validation = getJobsQuerySchema.safeParse(request.query);

    if (!validation.success) {
      return reply.code(400).send({
        success: false,
        message: "Invalid query parameters",
        errors: validation.error.issues,
      });
    }

    try {
      const result = await getJobs(validation.data);

      return reply.code(200).send({
        success: true,
        data: result.jobs,
        pagination: result.pagination,
      });
    } catch (error) {
      request.log.error(error);

      return reply.code(500).send({
        success: false,
        message: "Unable to retrieve jobs",
      });
    }
  });

  // Retrieve one job by UUID
  app.get("/api/v1/jobs/:id", async (request, reply) => {
    const validation = jobIdSchema.safeParse(request.params);

    if (!validation.success) {
      return reply.code(400).send({
        success: false,
        message: "Invalid job ID",
        errors: validation.error.issues,
      });
    }

    try {
      const job = await getJobById(validation.data.id);

      if (!job) {
        return reply.code(404).send({
          success: false,
          message: "Job not found",
        });
      }

      return reply.code(200).send({
        success: true,
        data: job,
      });
    } catch (error) {
      request.log.error(error);

      return reply.code(500).send({
        success: false,
        message: "Unable to retrieve job",
      });
    }
  });
}
