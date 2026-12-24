
# AETHER Cloud — Job Lifecycle Design

## 1. Purpose

Define the lifecycle and state transitions of
computational jobs submitted to AETHER Cloud.

## 2. Job States

| State | Description |
|---|---|
| QUEUED | Waiting for scheduling |
| SCHEDULED | Worker selected |
| RUNNING | Execution in progress |
| COMPLETED | Execution successful |
| FAILED | Execution unsuccessful |
| RETRY_WAIT | Waiting for retry |
| DEAD_LETTER | Retry limit exhausted |
| CANCEL_REQUESTED | Cancellation requested |
| CANCELLED | Job cancelled |

## 3. Normal Execution Flow

1. Client submits a job.
2. API validates the request.
3. Job is persisted in PostgreSQL.
4. Job enters the Redis queue.
5. Scheduler selects a suitable worker.
6. Worker starts execution.
7. Worker reports execution status.
8. Result is persisted.
9. Job becomes COMPLETED.

## 4. Failure Handling

- Temporary errors may trigger retries.
- Retries use exponential backoff with jitter.
- Retry attempts are bounded.
- Exhausted jobs enter DEAD_LETTER.
- Failed worker execution must be detected.

## 5. Reliability Requirements

- Jobs must not silently disappear.
- Duplicate deliveries must be handled safely.
- State transitions must be validated.
- Job execution history must be retained.
- Cancellation must be handled explicitly.

## 6. Initial Retry Policy

Maximum automatic attempts: 3

Retry delays:
- Attempt 1: approximately 2 seconds
- Attempt 2: approximately 4 seconds
- Attempt 3: approximately 8 seconds

Actual delays will include jitter and will be
configurable.

## 7. Terminal States

- COMPLETED
- CANCELLED
- DEAD_LETTER

Terminal states cannot transition back into
ordinary execution.
