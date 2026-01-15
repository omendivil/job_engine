"""
SQLite-based storage layer with atomic job leasing.
"""

import json
import sqlite3
import time
from contextlib import contextmanager
from typing import Optional, List, Dict, Any

from engine.models import Job, JobState, JobEvent


class Storage:
    """
    Manages job persistence and atomic leasing using SQLite.
    
    Key operations:
    - Atomic job leasing with RETURNING clause
    - State transitions with event logging
    - Expired lease recovery
    """
    
    def __init__(self, db_path: str = "job_engine.db"):
        self.db_path = db_path
        self._init_db()
    
    def _init_db(self):
        """Initialize database schema."""
        with self._get_connection() as conn:
            # Jobs table
            conn.execute("""
                CREATE TABLE IF NOT EXISTS jobs (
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
                    last_error TEXT,
                    
                    CHECK(state IN ('PENDING', 'LEASED', 'RUNNING', 'SUCCEEDED', 'FAILED', 'DEAD'))
                )
            """)
            
            # Index for lease query performance
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_jobs_lease 
                ON jobs(state, next_run_at, lease_expires_at)
            """)
            
            # Job events table (append-only audit log)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS job_events (
                    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    job_id TEXT NOT NULL,
                    timestamp REAL NOT NULL,
                    worker_id TEXT,
                    from_state TEXT,
                    to_state TEXT NOT NULL,
                    attempt INTEGER,
                    duration_ms INTEGER,
                    error TEXT,
                    
                    FOREIGN KEY(job_id) REFERENCES jobs(job_id)
                )
            """)
            
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_events_job 
                ON job_events(job_id, timestamp)
            """)
            
            conn.commit()
    
    @contextmanager
    def _get_connection(self):
        """Get database connection with proper cleanup."""
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        try:
            yield conn
        finally:
            conn.close()
    
    def create_job(self, job: Job) -> None:
        """
        Persist a new job to the database.
        """
        with self._get_connection() as conn:
            conn.execute("""
                INSERT INTO jobs (
                    job_id, type, payload, state, attempt, max_attempts,
                    created_at, updated_at, next_run_at, lease_owner, 
                    lease_expires_at, last_error
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                job.job_id,
                job.type,
                json.dumps(job.payload),
                job.state.value,
                job.attempt,
                job.max_attempts,
                job.created_at,
                job.updated_at,
                job.next_run_at,
                job.lease_owner,
                job.lease_expires_at,
                job.last_error,
            ))
            
            # Log creation event
            self._log_event(
                conn=conn,
                job_id=job.job_id,
                timestamp=job.created_at,
                to_state=job.state.value,
                attempt=job.attempt,
            )
            
            conn.commit()
    
    def lease_next_job(self, worker_id: str, lease_ttl: int = 30) -> Optional[Job]:
        """
        Atomically lease the next available job.
        
        Uses BEGIN IMMEDIATE for write lock and RETURNING clause
        to confirm lease acquisition.
        
        Args:
            worker_id: Unique identifier for the worker
            lease_ttl: Lease duration in seconds (default: 30)
        
        Returns:
            Leased job or None if no jobs available
        """
        now = time.time()
        expires_at = now + lease_ttl
        
        with self._get_connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                cursor = conn.execute("""
                    UPDATE jobs
                    SET 
                        state = 'LEASED',
                        lease_owner = ?,
                        lease_expires_at = ?,
                        updated_at = ?
                    WHERE job_id = (
                        SELECT job_id
                        FROM jobs
                        WHERE state = 'PENDING'
                          AND next_run_at <= ?
                        ORDER BY next_run_at ASC
                        LIMIT 1
                    )
                    RETURNING *
                """, (worker_id, expires_at, now, now))
                
                row = cursor.fetchone()
                
                if row:
                    job = self._row_to_job(row)
                    
                    # Log lease event
                    self._log_event(
                        conn=conn,
                        job_id=job.job_id,
                        timestamp=now,
                        worker_id=worker_id,
                        from_state="PENDING",
                        to_state="LEASED",
                        attempt=job.attempt,
                    )
                    
                    conn.commit()
                    return job
                else:
                    conn.commit()
                    return None
            except Exception:
                conn.rollback()
                raise
    
    def transition_job(
        self,
        job_id: str,
        to_state: JobState,
        worker_id: Optional[str] = None,
        attempt: Optional[int] = None,
        next_run_at: Optional[float] = None,
        last_error: Optional[str] = None,
        duration_ms: Optional[int] = None,
    ) -> None:
        """
        Transition a job to a new state and log the event.
        
        Args:
            job_id: Job identifier
            to_state: Target state
            worker_id: Worker performing the transition
            attempt: Updated attempt count (if changed)
            next_run_at: Scheduled retry time (for PENDING after FAILED)
            last_error: Error message (for FAILED/DEAD)
            duration_ms: Execution duration (for SUCCEEDED/FAILED)
        """
        now = time.time()
        
        with self._get_connection() as conn:
            # Get current state for logging
            cursor = conn.execute("SELECT state FROM jobs WHERE job_id = ?", (job_id,))
            row = cursor.fetchone()
            if not row:
                raise ValueError(f"Job {job_id} not found")
            
            from_state = row["state"]
            
            # Build update query dynamically
            updates = ["state = ?", "updated_at = ?"]
            params = [to_state.value, now]
            
            if attempt is not None:
                updates.append("attempt = ?")
                params.append(attempt)
            
            if next_run_at is not None:
                updates.append("next_run_at = ?")
                params.append(next_run_at)
            
            if last_error is not None:
                updates.append("last_error = ?")
                params.append(last_error)
            
            # Clear lease on terminal states
            if to_state in (JobState.SUCCEEDED, JobState.DEAD, JobState.PENDING):
                updates.extend(["lease_owner = NULL", "lease_expires_at = NULL"])
            
            params.append(job_id)
            
            conn.execute(f"""
                UPDATE jobs
                SET {', '.join(updates)}
                WHERE job_id = ?
            """, params)
            
            # Log transition event
            self._log_event(
                conn=conn,
                job_id=job_id,
                timestamp=now,
                worker_id=worker_id,
                from_state=from_state,
                to_state=to_state.value,
                attempt=attempt,
                duration_ms=duration_ms,
                error=last_error,
            )
            
            conn.commit()
    
    def get_job(self, job_id: str) -> Optional[Job]:
        """Retrieve a job by ID."""
        with self._get_connection() as conn:
            cursor = conn.execute("SELECT * FROM jobs WHERE job_id = ?", (job_id,))
            row = cursor.fetchone()
            return self._row_to_job(row) if row else None
    
    def get_job_events(self, job_id: str) -> List[JobEvent]:
        """Retrieve all events for a job, ordered by timestamp."""
        with self._get_connection() as conn:
            cursor = conn.execute("""
                SELECT * FROM job_events 
                WHERE job_id = ? 
                ORDER BY timestamp ASC
            """, (job_id,))
            
            return [self._row_to_event(row) for row in cursor.fetchall()]
    
    def get_queue_depths(self) -> Dict[str, int]:
        """Get current queue depths by state."""
        with self._get_connection() as conn:
            cursor = conn.execute("""
                SELECT state, COUNT(*) as count
                FROM jobs
                WHERE state IN ('PENDING', 'RUNNING')
                GROUP BY state
            """)
            
            depths = {"PENDING": 0, "RUNNING": 0}
            for row in cursor:
                depths[row["state"]] = row["count"]
            
            return depths
    
    def get_all_jobs(self, state: Optional[JobState] = None) -> List[Job]:
        """Get all jobs, optionally filtered by state."""
        with self._get_connection() as conn:
            if state:
                cursor = conn.execute("SELECT * FROM jobs WHERE state = ?", (state.value,))
            else:
                cursor = conn.execute("SELECT * FROM jobs")
            
            return [self._row_to_job(row) for row in cursor.fetchall()]
    
    def recover_expired_leases(self) -> int:
        """
        Reset jobs with expired leases back to PENDING.
        
        Returns:
            Number of jobs recovered
        """
        now = time.time()
        
        with self._get_connection() as conn:
            cursor = conn.execute("""
                UPDATE jobs
                SET 
                    state = 'PENDING',
                    lease_owner = NULL,
                    lease_expires_at = NULL,
                    updated_at = ?
                WHERE state IN ('LEASED', 'RUNNING')
                  AND lease_expires_at < ?
                RETURNING job_id, lease_owner
            """, (now, now))
            
            recovered_jobs = cursor.fetchall()
            
            # Log recovery events
            for row in recovered_jobs:
                self._log_event(
                    conn=conn,
                    job_id=row["job_id"],
                    timestamp=now,
                    worker_id=row["lease_owner"],
                    from_state="LEASED/RUNNING",
                    to_state="PENDING",
                    error="Lease expired - recovered",
                )
            
            conn.commit()
            return len(recovered_jobs)
    
    def _log_event(
        self,
        conn: sqlite3.Connection,
        job_id: str,
        timestamp: float,
        to_state: str,
        worker_id: Optional[str] = None,
        from_state: Optional[str] = None,
        attempt: Optional[int] = None,
        duration_ms: Optional[int] = None,
        error: Optional[str] = None,
    ) -> None:
        """Log a job event to the audit log."""
        conn.execute("""
            INSERT INTO job_events (
                job_id, timestamp, worker_id, from_state, to_state,
                attempt, duration_ms, error
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """, (job_id, timestamp, worker_id, from_state, to_state, attempt, duration_ms, error))
    
    def _row_to_job(self, row: sqlite3.Row) -> Job:
        """Convert database row to Job object."""
        return Job(
            job_id=row["job_id"],
            type=row["type"],
            payload=json.loads(row["payload"]),
            state=JobState(row["state"]),
            attempt=row["attempt"],
            max_attempts=row["max_attempts"],
            created_at=row["created_at"],
            updated_at=row["updated_at"],
            next_run_at=row["next_run_at"],
            lease_owner=row["lease_owner"],
            lease_expires_at=row["lease_expires_at"],
            last_error=row["last_error"],
        )
    
    def _row_to_event(self, row: sqlite3.Row) -> JobEvent:
        """Convert database row to JobEvent object."""
        return JobEvent(
            job_id=row["job_id"],
            timestamp=row["timestamp"],
            worker_id=row["worker_id"],
            from_state=row["from_state"],
            to_state=row["to_state"],
            attempt=row["attempt"],
            duration_ms=row["duration_ms"],
            error=row["error"],
        )
