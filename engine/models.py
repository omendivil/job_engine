"""
Data models for the job processing engine.
"""

from dataclasses import dataclass
from enum import Enum
from typing import Optional, Dict, Any


class JobState(Enum):
    """Job state machine states."""
    PENDING = "PENDING"
    LEASED = "LEASED"
    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    DEAD = "DEAD"


@dataclass
class Job:
    """
    Represents a job in the system.
    
    Job lifecycle:
    PENDING → LEASED → RUNNING → SUCCEEDED
                       ↓
                     FAILED → PENDING (retry) or DEAD (max attempts)
    """
    job_id: str
    type: str
    payload: Dict[str, Any]
    state: JobState
    attempt: int
    max_attempts: int
    created_at: float
    updated_at: float
    next_run_at: float
    lease_owner: Optional[str] = None
    lease_expires_at: Optional[float] = None
    last_error: Optional[str] = None
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert job to dictionary for display."""
        return {
            "job_id": self.job_id,
            "type": self.type,
            "payload": self.payload,
            "state": self.state.value,
            "attempt": self.attempt,
            "max_attempts": self.max_attempts,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "next_run_at": self.next_run_at,
            "lease_owner": self.lease_owner,
            "lease_expires_at": self.lease_expires_at,
            "last_error": self.last_error,
        }


@dataclass
class JobEvent:
    """
    Append-only audit log entry for job state transitions.
    """
    job_id: str
    timestamp: float
    to_state: str
    worker_id: Optional[str] = None
    from_state: Optional[str] = None
    attempt: Optional[int] = None
    duration_ms: Optional[int] = None
    error: Optional[str] = None
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert event to dictionary for display."""
        return {
            "job_id": self.job_id,
            "timestamp": self.timestamp,
            "worker_id": self.worker_id,
            "from_state": self.from_state,
            "to_state": self.to_state,
            "attempt": self.attempt,
            "duration_ms": self.duration_ms,
            "error": self.error,
        }


@dataclass
class MetricsSnapshot:
    """
    Point-in-time snapshot of system metrics.
    In-memory only, resets on each engine run.
    """
    jobs_submitted_total: int = 0
    jobs_succeeded_total: int = 0
    jobs_failed_total: int = 0
    jobs_dead_total: int = 0
    retries_total: int = 0
    queue_depth_pending: int = 0
    queue_depth_running: int = 0
    
    def to_dict(self) -> Dict[str, int]:
        """Convert metrics to dictionary for display."""
        return {
            "jobs_submitted_total": self.jobs_submitted_total,
            "jobs_succeeded_total": self.jobs_succeeded_total,
            "jobs_failed_total": self.jobs_failed_total,
            "jobs_dead_total": self.jobs_dead_total,
            "retries_total": self.retries_total,
            "queue_depth_pending": self.queue_depth_pending,
            "queue_depth_running": self.queue_depth_running,
        }
