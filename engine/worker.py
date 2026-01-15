"""
Worker pool and job execution logic.
"""

import logging
import threading
import time
import traceback
from typing import Optional

from engine.handlers import HandlerRegistry
from engine.metrics import Metrics
from engine.models import Job, JobState
from engine.retry import RetryPolicy
from engine.storage import Storage


logger = logging.getLogger(__name__)


class Worker:
    """
    Individual worker that leases and executes jobs.
    
    Each worker runs in its own thread and independently:
    1. Leases a job from the database
    2. Transitions to RUNNING
    3. Executes the handler
    4. Transitions to SUCCEEDED or handles failure
    """
    
    def __init__(
        self,
        worker_id: str,
        storage: Storage,
        handlers: HandlerRegistry,
        metrics: Metrics,
        retry_policy: RetryPolicy,
        stop_event: threading.Event,
        poll_interval: float = 0.5,
    ):
        self.worker_id = worker_id
        self.storage = storage
        self.handlers = handlers
        self.metrics = metrics
        self.retry_policy = retry_policy
        self.stop_event = stop_event
        self.poll_interval = poll_interval
    
    def run(self):
        """
        Main worker loop.
        
        Continuously lease and execute jobs until stop_event is set.
        """
        logger.info(
            f"Worker started",
            extra={"worker_id": self.worker_id}
        )
        
        while not self.stop_event.is_set():
            try:
                if not self.run_once():
                    # No jobs available, sleep before polling again
                    time.sleep(self.poll_interval)
            except Exception as e:
                logger.error(
                    f"Worker error: {str(e)}",
                    extra={"worker_id": self.worker_id, "error": str(e)}
                )
                time.sleep(1)  # Back off on error
        
        logger.info(
            f"Worker stopped",
            extra={"worker_id": self.worker_id}
        )
    
    def run_once(self) -> bool:
        """
        Lease and execute one job.
        
        Returns:
            True if a job was processed, False if no jobs available
        """
        # Lease next available job
        job = self.storage.lease_next_job(self.worker_id, lease_ttl=30)
        
        if not job:
            return False
        
        logger.info(
            f"Leased job",
            extra={
                "job_id": job.job_id,
                "worker_id": self.worker_id,
                "job_type": job.type,
                "attempt": job.attempt + 1,
                "transition": "PENDING->LEASED",
            }
        )
        
        try:
            self.execute_job(job)
        except Exception as e:
            logger.error(
                f"Job execution failed: {str(e)}",
                extra={
                    "job_id": job.job_id,
                    "worker_id": self.worker_id,
                    "error": str(e),
                }
            )
            self.handle_failure(job, e)
        
        return True
    
    def execute_job(self, job: Job):
        """
        Execute a job and handle success.
        
        Args:
            job: The leased job to execute
        """
        # Transition to RUNNING
        self.storage.transition_job(
            job_id=job.job_id,
            to_state=JobState.RUNNING,
            worker_id=self.worker_id,
            attempt=job.attempt + 1,
        )
        
        logger.info(
            f"Executing job",
            extra={
                "job_id": job.job_id,
                "worker_id": self.worker_id,
                "job_type": job.type,
                "attempt": job.attempt + 1,
                "transition": "LEASED->RUNNING",
            }
        )
        
        # Execute handler
        start_time = time.time()
        
        # Update job object with incremented attempt for handler
        job.attempt += 1
        
        result = self.handlers.execute(job)
        
        duration_ms = int((time.time() - start_time) * 1000)
        
        # Success - transition to SUCCEEDED
        self.storage.transition_job(
            job_id=job.job_id,
            to_state=JobState.SUCCEEDED,
            worker_id=self.worker_id,
            attempt=job.attempt,
            duration_ms=duration_ms,
        )
        
        logger.info(
            f"Job succeeded",
            extra={
                "job_id": job.job_id,
                "worker_id": self.worker_id,
                "job_type": job.type,
                "attempt": job.attempt,
                "duration_ms": duration_ms,
                "transition": "RUNNING->SUCCEEDED",
            }
        )
        
        self.metrics.increment("jobs_succeeded_total")
    
    def handle_failure(self, job: Job, error: Exception):
        """
        Handle job failure with retry logic.
        
        Args:
            job: The failed job
            error: The exception that caused the failure
        """
        error_msg = f"{type(error).__name__}: {str(error)}"
        error_trace = traceback.format_exc()
        
        # Update attempt count
        job.attempt += 1
        
        # Determine next state and run time
        next_state, next_run_at, next_attempt = self.retry_policy.get_next_state_and_run_time(
            job, error_msg
        )
        
        # Transition to FAILED first
        self.storage.transition_job(
            job_id=job.job_id,
            to_state=JobState.FAILED,
            worker_id=self.worker_id,
            attempt=next_attempt,
            last_error=error_trace,
        )
        
        self.metrics.increment("jobs_failed_total")
        
        if next_state == JobState.PENDING:
            # Retry - transition back to PENDING with backoff
            backoff_delay = next_run_at - time.time()
            
            self.storage.transition_job(
                job_id=job.job_id,
                to_state=JobState.PENDING,
                worker_id=self.worker_id,
                attempt=next_attempt,
                next_run_at=next_run_at,
            )
            
            logger.warning(
                f"Job will retry after backoff",
                extra={
                    "job_id": job.job_id,
                    "worker_id": self.worker_id,
                    "job_type": job.type,
                    "attempt": next_attempt,
                    "max_attempts": job.max_attempts,
                    "backoff_seconds": int(backoff_delay),
                    "transition": "FAILED->PENDING",
                    "error": error_msg,
                }
            )
            
            self.metrics.increment("retries_total")
        
        elif next_state == JobState.DEAD:
            # Max attempts reached - move to DEAD
            self.storage.transition_job(
                job_id=job.job_id,
                to_state=JobState.DEAD,
                worker_id=self.worker_id,
                attempt=next_attempt,
                last_error=error_trace,
            )
            
            logger.error(
                f"Job moved to DEAD after max attempts",
                extra={
                    "job_id": job.job_id,
                    "worker_id": self.worker_id,
                    "job_type": job.type,
                    "attempt": next_attempt,
                    "max_attempts": job.max_attempts,
                    "transition": "FAILED->DEAD",
                    "error": error_msg,
                }
            )
            
            self.metrics.increment("jobs_dead_total")


class WorkerPool:
    """
    Manages a pool of worker threads.
    
    Responsibilities:
    - Start N worker threads
    - Recover expired leases on startup (REQUIRED)
    - Graceful shutdown
    """
    
    def __init__(
        self,
        num_workers: int,
        storage: Storage,
        handlers: HandlerRegistry,
        metrics: Metrics,
        retry_policy: Optional[RetryPolicy] = None,
    ):
        self.num_workers = num_workers
        self.storage = storage
        self.handlers = handlers
        self.metrics = metrics
        self.retry_policy = retry_policy or RetryPolicy()
        self.stop_event = threading.Event()
        self.threads: list[threading.Thread] = []
    
    def start(self):
        """
        Start the worker pool.
        
        REQUIRED: Automatically recovers expired leases on startup.
        """
        # REQUIRED: Recover expired leases before starting workers
        logger.info("Recovering expired leases...")
        recovered = self.storage.recover_expired_leases()
        if recovered > 0:
            logger.info(
                f"Recovered expired leases",
                extra={"count": recovered}
            )
        else:
            logger.info("No expired leases to recover")
        
        # Start worker threads
        for i in range(self.num_workers):
            worker_id = f"worker-{i + 1}"
            worker = Worker(
                worker_id=worker_id,
                storage=self.storage,
                handlers=self.handlers,
                metrics=self.metrics,
                retry_policy=self.retry_policy,
                stop_event=self.stop_event,
            )
            
            thread = threading.Thread(
                target=worker.run,
                name=worker_id,
                daemon=False,
            )
            thread.start()
            self.threads.append(thread)
        
        logger.info(
            f"Worker pool started",
            extra={"count": self.num_workers}
        )
    
    def stop(self, timeout: int = 30):
        """
        Gracefully stop the worker pool.
        
        Args:
            timeout: Maximum time to wait for workers to finish (seconds)
        """
        logger.info("Stopping worker pool...")
        self.stop_event.set()
        
        for thread in self.threads:
            thread.join(timeout=timeout)
            if thread.is_alive():
                logger.warning(
                    f"Worker did not stop gracefully",
                    extra={"worker_id": thread.name}
                )
        
        logger.info("Worker pool stopped")
    
    def wait(self):
        """
        Block until interrupted (e.g., Ctrl+C).
        """
        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            logger.info("Received shutdown signal")
            self.stop()
