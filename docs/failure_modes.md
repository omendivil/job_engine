# Failure Modes and Recovery

This document describes how the Job Engine handles various failure scenarios.

## Failure Scenarios

### 1. Worker Crashes Mid-Job

**Scenario:** A worker thread/process crashes while executing a job.

**Detection:**
- Job remains in `LEASED` or `RUNNING` state
- Lease expires after TTL (default: 30 seconds)
- No worker actively processing the job

**Recovery:**
```
Job State: RUNNING
Lease: worker-1, expires_at=T1

[Worker-1 crashes at T0]

At T1+:
  - Lease expired
  - `engine run` calls recover_expired_leases()
  - Job transitions: RUNNING → PENDING
  - Job can be leased again
```

**Outcome:**
- Job re-queued automatically
- Will retry according to retry policy
- Logged in audit trail as "Lease expired - recovered"

**Example:**
```bash
# Submit job
engine submit --type sleep --payload-json '{"duration": 10}'

# Start worker
engine run --workers 1 &
WORKER_PID=$!

# Kill worker mid-execution
sleep 2
kill -9 $WORKER_PID

# Wait for lease to expire
sleep 30

# Restart with automatic recovery
engine run --workers 1
# Output: "Recovered 1 expired leases"
```

### 2. Engine Restart with Leased Jobs

**Scenario:** The entire engine process terminates (crash, power loss, SIGKILL) while jobs are in progress.

**State at shutdown:**
- Some jobs in `LEASED` state
- Some jobs in `RUNNING` state
- Leases will expire

**Recovery on startup:**
```bash
engine run --workers 4
```

**What happens:**
1. Worker pool startup calls `recover_expired_leases()` (REQUIRED)
2. All jobs with `lease_expires_at < now` reset to `PENDING`
3. Jobs can be processed normally
4. Recovery events logged to `job_events`

**Guarantees:**
- No jobs lost
- All in-flight jobs recovered
- At-least-once execution (jobs may execute twice)

**Example log output:**
```
[INFO] Recovering expired leases...
[INFO] Recovered expired leases count=3
[INFO] Worker pool started count=4
```

### 3. Job Repeatedly Fails → DEAD

**Scenario:** A job fails on every attempt until max_attempts reached.

**Progression:**
```
Attempt 1: PENDING → LEASED → RUNNING → FAILED → PENDING (retry in ~2s)
Attempt 2: PENDING → LEASED → RUNNING → FAILED → PENDING (retry in ~4s)
Attempt 3: PENDING → LEASED → RUNNING → FAILED → PENDING (retry in ~8s)
Attempt 4: PENDING → LEASED → RUNNING → FAILED → PENDING (retry in ~16s)
Attempt 5: PENDING → LEASED → RUNNING → FAILED → DEAD (max attempts reached)
```

**Terminal state:**
- Job in `DEAD` state
- `last_error` contains final error message
- Never retries automatically
- Preserved in database for inspection

**Inspection:**
```bash
engine show <JOB_ID>
```

**Output:**
```
=== Job Details ===
State:           DEAD
Attempt:         5/5
Last error:      RuntimeError: Job failed

=== Event History ===
[timestamp] PENDING → LEASED
[timestamp] LEASED → RUNNING
[timestamp] RUNNING → FAILED
[timestamp] FAILED → PENDING
... (repeated)
[timestamp] RUNNING → FAILED
[timestamp] FAILED → DEAD
```

**Recovery options:**
1. Manual intervention (fix root cause)
2. Resubmit as new job
3. Leave in DEAD state for audit

### 4. Multiple Workers Compete for Same Job

**Scenario:** Multiple worker threads try to lease the same job simultaneously.

**Atomic leasing prevents double-execution:**

```
Workers: [W1, W2, W3, W4] all call lease_next_job()

SQLite transaction isolation:
  - W1 acquires write lock (BEGIN IMMEDIATE)
  - W1 updates job, returns result
  - W1 commits
  - W2-W4 acquire lock sequentially
  - W2-W4 see no PENDING jobs matching criteria
  - W2-W4 return None
  
Result: Only W1 got the job
```

**Guarantees:**
- Only one worker leases each job
- No race conditions
- No double execution (unless lease expires)

**Verified by test:**
```python
# test_storage.py::test_concurrent_lease_no_double_assignment
# 10 threads compete for 1 job
# Only 1 succeeds
```

### 5. Database File Corruption

**Scenario:** SQLite database file becomes corrupted (disk failure, file system error).

**Detection:**
```
sqlite3.DatabaseError: database disk image is malformed
```

**Recovery:**
- No automatic recovery (data loss occurred)
- Restore from backup if available
- Otherwise, start fresh with `rm job_engine.db`

**Prevention:**
- Store database on reliable storage
- Regular backups if jobs are critical
- SQLite's write-ahead logging (WAL) provides some protection

### 6. Lease Expires During Execution

**Scenario:** A long-running job exceeds its lease TTL.

**Timeline:**
```
T0:   Worker-1 leases job (lease_expires_at = T0 + 30s)
T10:  Worker-1 starts executing (job state = RUNNING)
T30:  Lease expires (but Worker-1 still running)
T31:  Worker-2 calls recover_expired_leases()
T31:  Job transitions: RUNNING → PENDING
T32:  Worker-2 leases same job
T32:  Worker-2 starts executing (DUPLICATE EXECUTION)
T40:  Worker-1 finishes, tries to transition to SUCCEEDED
T40:  Error: Job not in expected state (now LEASED by Worker-2)
```

**Outcome:**
- Job executed twice (at-least-once semantics)
- First execution's result lost
- Second execution completes normally

**Mitigation:**
- Increase lease TTL for long jobs
- Make handlers idempotent
- Accept at-least-once semantics

### 7. Handler Raises Exception

**Scenario:** Job handler raises an exception during execution.

**Flow:**
```python
try:
    result = handlers.execute(job)
    # Success path
except Exception as e:
    # Failure path
    if job.attempt < job.max_attempts:
        # Retry with backoff
        transition_job(job_id, PENDING, next_run_at=now + backoff)
    else:
        # Move to DEAD
        transition_job(job_id, DEAD, last_error=str(e))
```

**Logged:**
- Error message in `last_error` field
- Full traceback in job_events
- Transition logged: RUNNING → FAILED

**Example:**
```bash
engine show <JOB_ID>
```

**Output:**
```
Last error:
  RuntimeError: Division by zero
  Traceback (most recent call last):
    File "handlers.py", line 42, in my_handler
      result = 10 / 0
  ZeroDivisionError: division by zero
```

### 8. No Workers Available

**Scenario:** Jobs submitted but no workers running.

**State:**
- Jobs remain in `PENDING` state
- No processing occurs
- Jobs persist in database

**Recovery:**
```bash
engine run --workers 4
# Workers start processing immediately
```

**No data loss** - jobs wait indefinitely until workers start.

### 9. Payload Schema Mismatch

**Scenario:** Job payload doesn't match handler expectations.

**Example:**
```python
def uppercase_text(job: Job):
    return job.payload["text"].upper()
    # KeyError if "text" not in payload
```

**Outcome:**
- Handler raises exception
- Job retries with backoff
- Eventually moves to DEAD
- Error logged in job_events

**Prevention:**
- Document expected schemas
- Add validation in handlers
- Use TypedDict or Pydantic (optional)

### 10. Concurrent Schema Changes

**Scenario:** Database schema changes while workers running.

**Risk:**
- SQLite schema changes are atomic
- But old workers may have stale schema

**Mitigation:**
- Stop all workers before schema changes
- Restart workers after migration
- Use versioned migrations if needed

**Current system:** Schema is fixed, no migrations needed.

## Recovery Commands

### Manual Recovery

```bash
# Recover expired leases without starting workers
engine recover
# Output: "Recovered N jobs with expired leases"
```

**Use cases:**
- Inspect system state before restarting
- Clear stuck jobs after debugging
- Manual intervention after crashes

### Automatic Recovery

```bash
# Automatic recovery on startup (REQUIRED)
engine run --workers 4
# Calls recover_expired_leases() before starting workers
```

**Always enabled** - no flag needed.

## Observability During Failures

### Structured Logs

All failures logged with:
```json
{
  "timestamp": 1642531200.0,
  "level": "ERROR",
  "message": "Job moved to DEAD after max attempts",
  "job_id": "abc-123",
  "worker_id": "worker-2",
  "job_type": "process_data",
  "attempt": 5,
  "max_attempts": 5,
  "transition": "FAILED->DEAD",
  "error": "RuntimeError: Failed to process"
}
```

### Job Event History

Every job has full audit trail:
```bash
engine show <JOB_ID>
```

Shows:
- All state transitions
- Which worker processed each attempt
- Error messages
- Durations
- Recovery events

### Metrics

```bash
engine metrics
```

Shows:
- Total jobs succeeded
- Total jobs failed
- Total jobs in DEAD state
- Current queue depths

## Best Practices

### For Handlers

1. **Make idempotent** - Handle duplicate execution gracefully
2. **Validate payloads** - Fail fast on invalid input
3. **Use timeouts** - Prevent hanging indefinitely
4. **Log liberally** - Aid debugging failed jobs

### For Operations

1. **Monitor DEAD jobs** - Investigate root causes
2. **Set appropriate max_attempts** - Balance retries vs. failure speed
3. **Tune lease TTL** - Match expected job duration
4. **Regular backups** - Protect against corruption

### For Development

1. **Test failure scenarios** - Use `always_fail` and `fail_n_times` handlers
2. **Inspect event history** - Understand job lifecycle
3. **Use `--json` logs** - Parse logs programmatically
4. **Run tests** - Verify atomic leasing behavior

## Summary

| Failure Mode | Recovery Mechanism | Data Loss? |
|--------------|-------------------|------------|
| Worker crash | Lease expiration → recovery | No |
| Engine restart | Auto-recovery on startup | No |
| Max retries | Move to DEAD state | No (preserved) |
| Concurrent leasing | Atomic transactions | No |
| DB corruption | Manual restore/restart | Yes |
| Lease timeout | Re-execution (at-least-once) | No |
| Handler exception | Retry with backoff | No |
| No workers | Jobs wait in PENDING | No |
| Schema mismatch | Handler fails → DEAD | No |

**Core guarantee:** Jobs are never silently lost. All failures are logged and observable.
