
# AETHER Cloud — Database Design

## 1. Database Technology

Primary database: PostgreSQL

Purpose:
- Persistent job storage
- User management
- Worker registration
- Job execution history
- Resource metadata

## 2. Database Tables

### 2.1 users

Stores platform user information.

Columns:
- id: UUID, Primary Key
- email: Unique email address
- created_at: Account creation timestamp

### 2.2 jobs

Stores computational job information.

Columns:
- id: UUID, Primary Key
- user_id: UUID, Foreign Key
- job_type: Job category
- status: Current execution status
- priority: Job priority
- payload: JSONB input data
- max_attempts: Maximum execution attempts
- idempotency_key: Duplicate submission protection
- created_at: Job creation timestamp
- updated_at: Last update timestamp

### 2.3 workers

Stores worker node information.

Columns:
- id: UUID, Primary Key
- name: Worker identifier
- status: Worker health status
- cpu_capacity: CPU capacity
- memory_capacity: Memory capacity
- last_heartbeat: Last heartbeat timestamp

### 2.4 job_attempts

Stores individual job execution attempts.

Columns:
- id: UUID, Primary Key
- job_id: UUID, Foreign Key
- worker_id: UUID, Foreign Key
- attempt_number: Execution attempt number
- status: Attempt status
- started_at: Execution start timestamp
- completed_at: Execution completion timestamp
- error_message: Failure information

## 3. Relationships

- One user can submit multiple jobs.
- One job can have multiple execution attempts.
- One worker can execute multiple job attempts.

## 4. Database Design Principles

- Use UUID primary keys.
- Use foreign key constraints.
- Use JSONB for flexible job payloads.
- Add indexes for frequently queried columns.
- Use transactions for related database changes.
- Preserve execution history.
- Protect duplicate submissions using idempotency keys.

## 5. Initial Indexing Strategy

Planned indexes:

- jobs(status)
- jobs(user_id, created_at)
- jobs(priority)
- job_attempts(job_id, attempt_number)
- workers(status)

Indexes will be evaluated using actual query plans and benchmarks.

## 6. Future Improvements

- Database connection pooling.
- Read replicas.
- Table partitioning.
- Archiving old job records.
- Query performance monitoring.
