"""
Job handler registry and test job implementations.
"""

import time
from typing import Callable, Any

from engine.models import Job


class HandlerRegistry:
    """
    Maps job types to handler functions.
    
    The engine does not interpret payloads - handlers are responsible
    for extracting and validating payload data.
    """
    
    def __init__(self):
        self._handlers: dict[str, Callable[[Job], Any]] = {}
    
    def register(self, job_type: str, handler: Callable[[Job], Any]):
        """
        Register a handler for a job type.
        
        Args:
            job_type: String identifier for the job type
            handler: Callable that takes a Job and returns a result
        """
        self._handlers[job_type] = handler
    
    def execute(self, job: Job) -> Any:
        """
        Execute the handler for a job.
        
        Args:
            job: The job to execute
        
        Returns:
            Handler result
        
        Raises:
            ValueError: If no handler registered for job type
            Exception: Any exception raised by the handler
        """
        handler = self._handlers.get(job.type)
        if not handler:
            raise ValueError(f"Unknown job type: {job.type}")
        
        return handler(job)
    
    def is_registered(self, job_type: str) -> bool:
        """Check if a handler is registered for a job type."""
        return job_type in self._handlers
    
    def get_registered_types(self) -> list[str]:
        """Get list of all registered job types."""
        return list(self._handlers.keys())


# ============================================================================
# Test Job Handlers
# ============================================================================

def uppercase_text(job: Job) -> str:
    """
    Convert text to uppercase.
    
    Expected payload: {"text": "string"}
    """
    text = job.payload.get("text", "")
    return text.upper()


def fail_n_times(job: Job) -> str:
    """
    Fail until attempt count reaches fail_count, then succeed.
    
    Uses engine's attempt counter (not payload state).
    
    Expected payload: {"fail_count": int}
    """
    fail_count = job.payload.get("fail_count", 3)
    
    # Note: job.attempt is 0-indexed, but we want to fail for first N attempts
    if job.attempt < fail_count:
        raise RuntimeError(
            f"Intentional failure (attempt {job.attempt + 1}/{fail_count})"
        )
    
    return f"Succeeded after {job.attempt + 1} attempts"


def always_fail(job: Job) -> None:
    """
    Always raises an exception.
    
    Expected payload: {} (empty or any)
    """
    message = job.payload.get("message", "This job always fails")
    raise RuntimeError(message)


def sleep_job(job: Job) -> str:
    """
    Sleep for specified duration.
    
    Expected payload: {"duration": float} (default: 1 second)
    """
    duration = job.payload.get("duration", 1.0)
    time.sleep(duration)
    return f"Slept for {duration} seconds"


def echo(job: Job) -> dict:
    """
    Echo back the payload (useful for testing).
    
    Expected payload: any
    """
    return {"echoed": job.payload}


# ============================================================================
# Factory Function
# ============================================================================

def create_default_registry() -> HandlerRegistry:
    """
    Create a handler registry with all test handlers pre-registered.
    
    Returns:
        HandlerRegistry with test job types
    """
    registry = HandlerRegistry()
    
    registry.register("uppercase_text", uppercase_text)
    registry.register("fail_n_times", fail_n_times)
    registry.register("always_fail", always_fail)
    registry.register("sleep", sleep_job)
    registry.register("echo", echo)
    
    return registry
