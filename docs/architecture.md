# Architecture

## Overview

The Job Engine is a Python-only, local job processing system designed for durability, correctness, and crash recovery. It provides at-least-once execution semantics without requiring external services.

## Core Principles

- **No web servers or REST APIs** - CLI-based interaction only
- **SQLite for persistence** - Single file database with ACID guarantees
- **Self-leasing workers** - Workers independently claim jobs from the database
- **At-least-once execution** - Jobs may execute multiple times due to retries/recovery
- **Crash recovery** - Expired leases automatically recovered on startup
- **Thread-based concurrency** - Simple, reliable threading model

## Component Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                        CLI (cli.py)                          │
│  submit | submit-batch | run | status | metrics | show      │
└──────────────────┬──────────────────────────────────────────┘
                   │
┌──────────────────▼──────────────────────────────────────────┐
│                   Storage Layer (storage.py)                 │
│  • Atomic job leasing with BEGIN IMMEDIATE                   │
│  • State transitions with event logging                      │
│  • Expired lease recovery                                    │
│                                                               │
│  ┌────────────────┐  ┌────────────────┐  ┌──────────────┐  │
│  │  jobs table    │  │ job_events     │  │ Queue depths │  │
│  │  (state+lease) │  │ (audit log)    │  │ (queries)    │  │
│  └────────────────┘  └────────────────┘  └──────────────┘  │
└──────────────────┬──────────────────────────────────────────┘
                   │
┌──────────────────▼──────────────────────────────────────────┐
│              Worker Pool (worker.py)                         │
│                                                               │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐                  │
│  │ Thread 1 │  │ Thread 2 │  │ Thread N │                  │
│  │ Worker   │  │ Worker   │  │ Worker   │                  │
│  └─────┬────┘  └─────┬────┘  └─────┬────┘                  │
│        │             │              │                        │
│        └─────────────┴──────────────┘                        │
│                      │                                        │
│           Lease → Execute → Succeed/Fail                     │
│                                                               │
└──────────────────┬──────────────────────────────────────────┘
                   │
┌──────────────────▼──────────────────────────────────────────┐
│            Handler Registry (handlers.py)                    │
│                                                               │
│  job.type → handler_function(job)                           │
│                                                               │
│  • uppercase_text                                            │
│  • fail_n_times                                              │
│  • always_fail                                               │
│  • sleep                                                     │
│  • echo                                                      │
└───────────────────────────────────────────────────────────────┘
```

## Data Model

### Job State Machine

```
PENDING → LEASED → RUNNING → SUCCEEDED
                   ↓
                 FAILED → PENDING (retry with backoff)
                   ↓
                 DEAD (max attempts reached)
```

### Database Schema

**jobs table:**
```sql
CREATE TABLE jobs (
    job_id TEXT PRIMARY KEY,
    type TEXT NOT NULL,
    payload TEXT NOT NULL,
    state TEXT NOT NULL,
    attempt INTEGER DEFAULT 0,
    max_attempts INTEGER DEFAULT 5,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    next_run_at REAL NOT NULL,
    lease_owner TEXT,
    lease_expires_at REAL,
    last_error TEXT
);
```

**job_events table (append-only audit log):**
```sql
CREATE TABLE job_events (
    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id TEXT NOT NULL,
    timestamp REAL NOT NULL,
    worker_id TEXT,
    from_state TEXT,
    to_state TEXT NOT NULL,
    attempt INTEGER,
    duration_ms INTEGER,
    error TEXT
);
```

## Atomic Leasing

The core correctness guarantee is atomic job leasing using SQLite's transaction model:

```sql
BEGIN IMMEDIATE;

UPDATE jobs
SET 
    state = 'LEASED',
    lease_owner = :worker_id,
    lease_expires_at = :expiration_time,
    updated_at = :now
WHERE job_id = (
    SELECT job_id
    FROM jobs
    WHERE state = 'PENDING'
      AND next_run_at <= :now
    ORDER BY next_run_at ASC
    LIMIT 1
)
RETURNING *;

COMMIT;
```

**Key properties:**
- `BEGIN IMMEDIATE` acquires write lock immediately
- Subquery + `LIMIT 1` ensures only one job is leased
- `RETURNING *` confirms lease acquisition
- Multiple workers safely compete without double-assignment

## Retry Policy

### Exponential Backoff

```
delay = min(base_delay * (2 ^ (attempt - 1)) + jitter, max_delay)
```

**Default configuration:**
- base_delay = 2 seconds
- max_delay = 300 seconds (5 minutes)
- jitter = 1 second (randomized)

**Example progression:**
- Attempt 1: ~2 seconds
- Attempt 2: ~4 seconds
- Attempt 3: ~8 seconds
- Attempt 4: ~16 seconds
- Attempt 5: ~32 seconds

### State Transitions on Failure

```python
if attempt < max_attempts:
    state = PENDING
    next_run_at = now + backoff_delay
    attempt += 1
else:
    state = DEAD
    # Job will never retry
```

## Worker Execution Flow

Each worker thread runs independently:

```python
while not stopped:
    # 1. Lease next available job
    job = storage.lease_next_job(worker_id, lease_ttl=30)
    
    if not job:
        sleep(0.5)  # Poll interval
        continue
    
    # 2. Transition to RUNNING
    storage.transition_job(job_id, RUNNING)
    
    # 3. Execute handler
    try:
        result = handlers.execute(job)
        
        # 4. Success
        storage.transition_job(job_id, SUCCEEDED)
        metrics.increment("jobs_succeeded_total")
    
    except Exception as e:
        # 5. Handle failure
        if should_retry(job):
            storage.transition_job(job_id, PENDING, 
                                 next_run_at=now + backoff)
            metrics.increment("retries_total")
        else:
            storage.transition_job(job_id, DEAD)
            metrics.increment("jobs_dead_total")
```

## Crash Recovery

### Lease Expiration

Every leased job has a TTL (default: 30 seconds). If a worker crashes:

1. Lease expires automatically
2. Job becomes eligible for recovery
3. Next `engine run` calls `recover_expired_leases()`
4. Job returns to PENDING state
5. Another worker can lease it

### Recovery Query

```sql
UPDATE jobs
SET 
    state = 'PENDING',
    lease_owner = NULL,
    lease_expires_at = NULL,
    updated_at = :now
WHERE state IN ('LEASED', 'RUNNING')
  AND lease_expires_at < :now
RETURNING job_id;
```

**Automatic on startup:** `engine run` MUST call recovery before starting workers.

## Observability

### Structured Logging

All state transitions logged with:
- job_id
- worker_id
- transition (e.g., "PENDING→LEASED")
- attempt
- duration_ms
- error (if any)

**Dual output modes:**
- Human-readable with colors (default)
- JSON structured logs (`--json` flag)

### Metrics

**In-memory counters (per run):**
- jobs_submitted_total
- jobs_succeeded_total
- jobs_failed_total
- jobs_dead_total
- retries_total

**Live from database:**
- queue_depth_pending
- queue_depth_running

## Handler Registration

Handlers are pure functions that receive a `Job` object:

```python
def my_handler(job: Job) -> Any:
    # Access job metadata
    attempt = job.attempt
    max_attempts = job.max_attempts
    
    # Access payload
    data = job.payload.get("key")
    
    # Perform work
    result = process(data)
    
    # Return result (optional)
    return result
```

**Registration:**
```python
registry = HandlerRegistry()
registry.register("my_job_type", my_handler)
```

**Engine does NOT validate payloads** - handlers are responsible for validation.

## Thread Safety

### Shared Resources

**Thread-safe:**
- SQLite database (automatic locking)
- Metrics counters (`threading.Lock`)

**Thread-local:**
- Worker ID
- Job execution context

### Concurrency Model

- N worker threads (configurable, default: 4)
- Each thread runs independent lease-execute loop
- No shared state beyond database and metrics
- Graceful shutdown via `threading.Event`

## Design Decisions

### Why SQLite?

- ACID transactions for correctness
- Single file deployment
- No external dependencies
- Sufficient for local job processing
- Built-in locking for concurrency

### Why Threads (not processes)?

- Simpler state sharing (metrics)
- Lower overhead
- Sufficient for I/O-bound jobs
- Python GIL not a concern for this workload

### Why At-Least-Once?

- Simpler to implement correctly
- Survives crashes without complex coordination
- Handlers can be made idempotent if needed
- Trade-off: correctness over performance

### Why No Web API?

- Reduces attack surface
- Simplifies deployment
- Focus on local job processing
- CLI provides complete functionality
