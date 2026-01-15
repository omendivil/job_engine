# Job Engine

A Python-only, local job processing engine with at-least-once execution semantics, crash recovery, and CLI-based operation.

## Overview

Job Engine is infrastructure for durable, asynchronous job processing without external dependencies. It provides:

- **Persistence** - SQLite-backed job storage with ACID guarantees
- **Crash Recovery** - Automatic lease expiration and recovery
- **Retry Logic** - Exponential backoff for failed jobs
- **Observability** - Structured logs and metrics
- **CLI Interface** - Complete system control from command line

**Design Goals:**
- Correctness over performance
- No web servers, REST APIs, or cloud services
- Simple threading model for concurrency
- At-least-once execution semantics

## Quick Start

### Installation

```bash
# Create virtual environment
python3 -m venv venv
source venv/bin/activate

# Install package
pip install -e .
```

### Basic Usage

```bash
# Submit a job
engine submit --type uppercase_text --payload-json '{"text": "hello world"}'

# Start workers (automatically recovers expired leases)
engine run --workers 4

# Check status
engine status

# View metrics
engine metrics

# Inspect specific job
engine show <JOB_ID>
```

### Batch Submission

```bash
# Submit all JSON files in directory
engine submit-batch ./examples/batch_jobs/
```

### Example Job File

```json
{
  "type": "uppercase_text",
  "payload": {
    "text": "hello world"
  }
}
```

## Architecture

### Job State Machine

```
PENDING → LEASED → RUNNING → SUCCEEDED
                   ↓
                 FAILED → PENDING (retry)
                   ↓
                 DEAD
```

### Components

- **CLI** (`cli.py`) - Command-line interface
- **Storage** (`storage.py`) - SQLite persistence with atomic leasing
- **Worker Pool** (`worker.py`) - Thread-based job execution
- **Handler Registry** (`handlers.py`) - Job type to function mapping
- **Retry Policy** (`retry.py`) - Exponential backoff calculations
- **Observability** (`observability.py`) - Structured logging
- **Metrics** (`metrics.py`) - Thread-safe counters

See [docs/architecture.md](docs/architecture.md) for detailed design.

## Features

### Atomic Job Leasing

Workers compete safely for jobs using SQLite transactions:

```sql
BEGIN IMMEDIATE;
UPDATE jobs SET state='LEASED', lease_owner=:worker_id ...
WHERE job_id = (SELECT job_id FROM jobs WHERE state='PENDING' LIMIT 1)
RETURNING *;
COMMIT;
```

Only one worker can lease each job - no race conditions.

### Crash Recovery

If a worker crashes, its lease expires and the job returns to PENDING:

```bash
engine run --workers 2 &
kill -9 $!  # Simulate crash

# Automatic recovery on next startup
engine run --workers 2
# Output: "Recovered N expired leases"
```

### Retry with Exponential Backoff

Failed jobs retry automatically with increasing delays:

- Attempt 1: ~2 seconds
- Attempt 2: ~4 seconds
- Attempt 3: ~8 seconds
- Attempt 4: ~16 seconds
- Attempt 5: ~32 seconds (or DEAD if max_attempts=5)

### Structured Logging

Two output modes:

**Human-readable (default):**
```
14:23:45 [INFO] Job succeeded job_id=abc123 worker_id=worker-1 duration_ms=150
```

**JSON (with `--json` flag):**
```json
{"timestamp": 1642531425, "level": "INFO", "message": "Job succeeded", 
 "job_id": "abc123", "worker_id": "worker-1", "duration_ms": 150}
```

### Event Audit Trail

Every job has complete history:

```bash
engine show abc-123
```

```
=== Job Details ===
ID:              abc-123
Type:            process_data
State:           SUCCEEDED
Attempt:         3/5

=== Event History ===
[2024-01-14 14:20:00] ? → PENDING
[2024-01-14 14:20:01] PENDING → LEASED worker=worker-1
[2024-01-14 14:20:01] LEASED → RUNNING worker=worker-1
[2024-01-14 14:20:02] RUNNING → FAILED error=ConnectionError
[2024-01-14 14:20:04] FAILED → PENDING (retry)
[2024-01-14 14:20:05] PENDING → LEASED worker=worker-2
[2024-01-14 14:20:05] LEASED → RUNNING worker=worker-2
[2024-01-14 14:20:06] RUNNING → SUCCEEDED duration=1200ms
```

## CLI Commands

### Submit Jobs

```bash
# Single job with inline payload
engine submit --type my_job --payload-json '{"key": "value"}'

# Single job with payload file
engine submit --type my_job --payload job.json

# Batch submission
engine submit-batch ./jobs/
```

### Run Workers

```bash
# Start 4 workers (default)
engine run

# Start N workers
engine run --workers 8

# Stop with Ctrl+C (graceful shutdown)
```

### Inspect System

```bash
# Show queue depths and job counts by state
engine status

# Show metrics snapshot
engine metrics

# Show job details and event history
engine show <JOB_ID>
```

### Manual Recovery

```bash
# Recover expired leases without starting workers
engine recover
```

### JSON Output

```bash
# All commands support JSON output
engine status --json
engine metrics --json
engine show <JOB_ID> --json
```

## Built-in Job Handlers

For testing and validation:

### `uppercase_text`
```json
{"type": "uppercase_text", "payload": {"text": "hello"}}
```
Returns: `"HELLO"`

### `fail_n_times`
```json
{"type": "fail_n_times", "payload": {"fail_count": 3}}
```
Fails first N attempts, then succeeds. Uses engine's attempt counter.

### `always_fail`
```json
{"type": "always_fail", "payload": {}}
```
Always raises exception. Tests DEAD state transition.

### `sleep`
```json
{"type": "sleep", "payload": {"duration": 5}}
```
Sleeps for N seconds. Tests long-running jobs.

### `echo`
```json
{"type": "echo", "payload": {"any": "data"}}
```
Returns payload unchanged. Tests data flow.

## Adding Custom Handlers

```python
from engine.models import Job
from engine.handlers import HandlerRegistry

def my_handler(job: Job):
    # Access job metadata
    print(f"Attempt {job.attempt}/{job.max_attempts}")
    
    # Access payload
    user_id = job.payload["user_id"]
    
    # Do work
    result = process_user(user_id)
    
    # Return result (optional)
    return result

# Register handler
registry = HandlerRegistry()
registry.register("my_job_type", my_handler)
```

## Configuration

### Database Location

```bash
# Default: ./job_engine.db
engine run

# Custom location
engine run --db-path /path/to/db.db
```

### Retry Configuration

Edit `engine/retry.py`:

```python
RetryPolicy(
    base_delay=2.0,      # Initial backoff
    max_delay=300.0,     # Max backoff (5 min)
    jitter=1.0           # Randomization
)
```

### Lease TTL

Edit `engine/worker.py`:

```python
storage.lease_next_job(worker_id, lease_ttl=30)  # 30 seconds
```

## Testing

### Run Unit Tests

```bash
pytest tests/ -v
```

### Test Coverage

- **Storage**: Atomic leasing, state transitions, recovery
- **Retry**: Backoff calculations, max attempts
- **Integration**: End-to-end job processing

### Demo Script

```bash
./examples/demo.sh
```

Demonstrates:
1. Job submission
2. Worker processing
3. Crash recovery
4. Retry behavior
5. Final metrics

## Failure Modes

The system handles these failure scenarios:

1. **Worker crashes** → Lease expires → Auto-recovery
2. **Engine restarts** → Recover on startup
3. **Job failures** → Retry with backoff
4. **Max retries** → Move to DEAD state
5. **Concurrent workers** → Atomic leasing prevents conflicts

See [docs/failure_modes.md](docs/failure_modes.md) for detailed analysis.

## Design Decisions

### Why SQLite?
- ACID transactions for correctness
- No external dependencies
- Single file deployment
- Built-in locking for concurrency

### Why Threads (not processes)?
- Simpler state sharing
- Lower overhead
- Sufficient for I/O-bound workloads

### Why At-Least-Once?
- Simpler to implement correctly
- Survives crashes without complex coordination
- Handlers can be idempotent if needed

### Why No Web API?
- Reduces attack surface
- Simplifies deployment
- CLI provides complete functionality

## Project Structure

```
job_engine/
├── engine/
│   ├── cli.py              # CLI commands
│   ├── models.py           # Data models
│   ├── storage.py          # SQLite persistence
│   ├── worker.py           # Worker pool
│   ├── handlers.py         # Job handlers
│   ├── retry.py            # Retry policy
│   ├── observability.py    # Logging
│   └── metrics.py          # Metrics
├── tests/
│   ├── test_storage.py     # Storage tests
│   └── test_retry.py       # Retry tests
├── examples/
│   ├── batch_jobs/         # Sample jobs
│   └── demo.sh             # Demo script
├── docs/
│   ├── architecture.md     # Design docs
│   └── failure_modes.md    # Failure analysis
├── setup.py
├── requirements.txt
└── README.md
```

## Limitations

- **Single machine** - No distributed execution
- **Python only** - No polyglot support
- **At-least-once** - Jobs may execute multiple times
- **No priorities** - FIFO processing only
- **No scheduled jobs** - Use `next_run_at` for delays
- **Thread-based** - GIL may limit CPU-bound jobs

## Roadmap

Potential enhancements (NOT in current scope):

- Job priorities
- Cron-style scheduling
- Dead letter queue UI
- Metrics persistence
- Job dependencies
- Rate limiting
- Job cancellation

## License

MIT License

## Contributing

This is infrastructure code. Contributions should focus on:

- Correctness
- Reliability
- Clarity
- Testing

Avoid adding:
- Web frameworks
- Cloud integrations
- Complex async patterns
- Performance optimizations (unless correctness-related)

## Support

For issues, see:
- [Architecture documentation](docs/architecture.md)
- [Failure mode analysis](docs/failure_modes.md)
- Unit tests for usage examples

---

**Remember:** This is infrastructure, not an application. Focus on durability and correctness over features and performance.
