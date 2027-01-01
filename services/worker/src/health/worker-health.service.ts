
import { pool } from "../config/database.js";

const HEALTH_CHECK_INTERVAL_MS = 10_000;
const HEARTBEAT_TIMEOUT_SECONDS = 30;

export function startWorkerHealthMonitor() {
  console.log("AETHER Worker Health Monitor started");

  const checkWorkers = async () => {
    try {
      const result = await pool.query(
        `
          UPDATE workers
          SET status = 'OFFLINE',
              updated_at = NOW()
          WHERE status = 'ONLINE'
            AND (
              last_heartbeat IS NULL
              OR last_heartbeat <
                NOW() - ($1 * INTERVAL '1 second')
            )
          RETURNING id, name
        `,
        [HEARTBEAT_TIMEOUT_SECONDS]
      );

      for (const worker of result.rows) {
        console.warn(
          `Worker marked OFFLINE: ${worker.name} (${worker.id})`
        );
      }
    } catch (error) {
      console.error("Worker health check failed:", error);
    }
  };

  // Run once immediately.
  void checkWorkers();

  const interval = setInterval(() => {
    void checkWorkers();
  }, HEALTH_CHECK_INTERVAL_MS);

  return () => {
    clearInterval(interval);
    console.log("AETHER Worker Health Monitor stopped");
  };
}
