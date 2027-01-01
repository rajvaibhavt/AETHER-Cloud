
import { randomUUID } from "node:crypto";
import { pool } from "../config/database.js";
import { jobQueue } from "./recovery.queue.js";

const DISPATCH_INTERVAL_MS = 5_000;
const BATCH_SIZE = 20;
const CLAIM_DURATION_SECONDS = 60;
const CLAIM_RENEWAL_INTERVAL_MS = 15_000;

interface OutboxEvent {
  id: string;
  event_type: string;
  aggregate_id: string;
  payload: {
    jobId?: string;
  };
  attempts: number;
}

let dispatchRunning = false;

async function claimPendingEvents(
  claimToken: string
): Promise<OutboxEvent[]> {
  const client = await pool.connect();

  try {
    await client.query("BEGIN");

    const result = await client.query<OutboxEvent>(
      `
        WITH pending_events AS (
          SELECT id
          FROM outbox_events
          WHERE published_at IS NULL
            AND (
              claim_expires_at IS NULL
              OR claim_expires_at <= NOW()
            )
          ORDER BY created_at
          LIMIT $1
          FOR UPDATE SKIP LOCKED
        )
        UPDATE outbox_events AS events
        SET claim_token = $2,
            claim_expires_at =
              NOW() + ($3 * INTERVAL '1 second')
        FROM pending_events
        WHERE events.id = pending_events.id
        RETURNING
          events.id,
          events.event_type,
          events.aggregate_id,
          events.payload,
          events.attempts
      `,
      [BATCH_SIZE, claimToken, CLAIM_DURATION_SECONDS]
    );

    await client.query("COMMIT");
    return result.rows;
  } catch (error) {
    await client.query("ROLLBACK");
    throw error;
  } finally {
    client.release();
  }
}

async function renewClaims(claimToken: string): Promise<void> {
  const result = await pool.query(
    `
      UPDATE outbox_events
      SET claim_expires_at =
        NOW() + ($1 * INTERVAL '1 second')
      WHERE claim_token = $2
        AND published_at IS NULL
        AND claim_expires_at > NOW()
    `,
    [CLAIM_DURATION_SECONDS, claimToken]
  );

  if (result.rowCount === 0) {
    console.warn(
      `Outbox claim renewal found no active events for token: ${claimToken}`
    );
  }
}

async function dispatchPendingEvents(): Promise<void> {
  if (dispatchRunning) return;

  dispatchRunning = true;

  const claimToken = randomUUID();

  let renewalRunning = false;

  let renewalTimer: NodeJS.Timeout | undefined;

  try {
    const events = await claimPendingEvents(claimToken);

    if (events.length === 0) return;

    console.log(
      `Outbox dispatcher claimed ${events.length} event(s)`
    );

    renewalTimer = setInterval(() => {
      if (renewalRunning) return;

      renewalRunning = true;

      void renewClaims(claimToken)
        .catch((error) => {
          console.error(
            "Outbox claim renewal failed:",
            error
          );
        })
        .finally(() => {
          renewalRunning = false;
        });
    }, CLAIM_RENEWAL_INTERVAL_MS);

    for (const event of events) {
      try {
        if (event.event_type !== "JOB_RECOVERY_REQUESTED") {
          throw new Error(
            `Unsupported outbox event: ${event.event_type}`
          );
        }

        const jobId = event.payload?.jobId;

        if (!jobId || jobId !== event.aggregate_id) {
          throw new Error(
            `Invalid job ID in outbox event: ${event.id}`
          );
        }

        await jobQueue.add(
          "execute-job",
          { jobId },
          {
            jobId: `recovery-${event.id}`,
            attempts: 10,
            backoff: {
              type: "exponential",
              delay: 2_000,
            },
            removeOnComplete: 1_000,
            removeOnFail: false,
          }
        );

        const published = await pool.query(
          `
            UPDATE outbox_events
            SET published_at = NOW(),
                attempts = attempts + 1,
                last_error = NULL,
                claim_token = NULL,
                claim_expires_at = NULL
            WHERE id = $1
              AND published_at IS NULL
              AND claim_token = $2
              AND claim_expires_at > NOW()
            RETURNING id
          `,
          [event.id, claimToken]
        );

        if (published.rowCount !== 1) {
          console.warn(
            `Outbox acknowledgement not updated: ${event.id}`
          );
          continue;
        }

        console.log(
          `Outbox event published: ${event.id} for job ${jobId}`
        );
      } catch (error) {
        const errorMessage =
          error instanceof Error ? error.message : String(error);

        try {
          // Keep the claim until expiry.
          // A Redis timeout may happen even when Redis accepted
          // the job, so releasing the claim immediately is unsafe.
          await pool.query(
            `
              UPDATE outbox_events
              SET attempts = attempts + 1,
                  last_error = $1
              WHERE id = $2
                AND published_at IS NULL
                AND claim_token = $3
                AND claim_expires_at > NOW()
            `,
            [errorMessage, event.id, claimToken]
          );
        } catch (databaseError) {
          console.error(
            `Could not update outbox event ${event.id}:`,
            databaseError
          );
        }

        console.error(
          `Outbox dispatch failed: ${event.id}`,
          errorMessage
        );
      }
    }
  } catch (error) {
    console.error("Outbox dispatcher error:", error);
  } finally {
    if (renewalTimer) {
      clearInterval(renewalTimer);
    }

    dispatchRunning = false;
  }
}

export function startOutboxDispatcher(): NodeJS.Timeout {
  console.log("AETHER Outbox Dispatcher started");

  void dispatchPendingEvents();

  return setInterval(() => {
    void dispatchPendingEvents();
  }, DISPATCH_INTERVAL_MS);
}
