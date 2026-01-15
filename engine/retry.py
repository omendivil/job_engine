"""
Retry policy and exponential backoff calculations.
"""

import random
import time
from typing import Tuple

from engine.models import Job, JobState


class RetryPolicy:
    """
    Manages retry logic and exponential backoff calculations.
    
    Default configuration:
    - base_delay: 2 seconds
    - max_delay: 300 seconds (5 minutes)
    - jitter: 1 second
    - default max_attempts: 5
    """
    
    def __init__(
        self,
        base_delay: float = 2.0,
        max_delay: float = 300.0,
        jitter: float = 1.0,
    ):
        self.base_delay = base_delay
        self.max_delay = max_delay
        self.jitter = jitter
    
    def calculate_backoff(self, attempt: int) -> float:
        """
        Calculate exponential backoff delay with jitter.
        
        Formula: min(base_delay * (2 ** (attempt - 1)) + random(0, jitter), max_delay)
        
        Args:
            attempt: Current attempt number (1-based)
        
        Returns:
            Delay in seconds before next retry
        """
        exponential_delay = self.base_delay * (2 ** (attempt - 1))
        jitter_amount = random.uniform(0, self.jitter)
        delay = min(exponential_delay + jitter_amount, self.max_delay)
        
        return delay
    
    def should_retry(self, job: Job) -> bool:
        """
        Determine if a job should be retried.
        
        Args:
            job: The failed job
        
        Returns:
            True if job should be retried, False if it should move to DEAD
        """
        return job.attempt < job.max_attempts
    
    def get_next_state_and_run_time(self, job: Job, error: str) -> Tuple[JobState, float, int]:
        """
        Determine next state, run time, and attempt count after a failure.
        
        Args:
            job: The failed job
            error: Error message from the failure
        
        Returns:
            Tuple of (next_state, next_run_at, next_attempt)
        """
        next_attempt = job.attempt + 1
        
        if self.should_retry(job):
            # Retry with backoff
            backoff_delay = self.calculate_backoff(next_attempt)
            next_run_at = time.time() + backoff_delay
            next_state = JobState.PENDING
        else:
            # Max attempts reached - move to DEAD
            next_run_at = time.time()
            next_state = JobState.DEAD
        
        return next_state, next_run_at, next_attempt
