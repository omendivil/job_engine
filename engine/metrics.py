"""
Thread-safe in-memory metrics tracking.
Metrics reset on each engine run.
"""

import threading
from typing import Dict

from engine.models import MetricsSnapshot
from engine.storage import Storage


class Metrics:
    """
    Thread-safe in-memory metrics collector.
    
    Tracks cumulative counters for job lifecycle events.
    Resets on each engine invocation (not persisted).
    """
    
    def __init__(self):
        self._lock = threading.Lock()
        self._counters: Dict[str, int] = {
            "jobs_submitted_total": 0,
            "jobs_succeeded_total": 0,
            "jobs_failed_total": 0,
            "jobs_dead_total": 0,
            "retries_total": 0,
        }
    
    def increment(self, metric_name: str, value: int = 1):
        """
        Atomically increment a counter.
        
        Args:
            metric_name: Name of the metric to increment
            value: Amount to increment by (default: 1)
        """
        with self._lock:
            if metric_name not in self._counters:
                self._counters[metric_name] = 0
            self._counters[metric_name] += value
    
    def get(self, metric_name: str) -> int:
        """
        Get current value of a counter.
        
        Args:
            metric_name: Name of the metric
        
        Returns:
            Current counter value
        """
        with self._lock:
            return self._counters.get(metric_name, 0)
    
    def snapshot(self, storage: Storage) -> MetricsSnapshot:
        """
        Create a point-in-time snapshot of all metrics.
        
        Combines in-memory counters with live queue depths from database.
        
        Args:
            storage: Storage instance to query queue depths
        
        Returns:
            MetricsSnapshot with all current values
        """
        # Copy counters atomically
        with self._lock:
            counters = self._counters.copy()
        
        # Query current queue depths from database
        queue_depths = storage.get_queue_depths()
        
        return MetricsSnapshot(
            jobs_submitted_total=counters.get("jobs_submitted_total", 0),
            jobs_succeeded_total=counters.get("jobs_succeeded_total", 0),
            jobs_failed_total=counters.get("jobs_failed_total", 0),
            jobs_dead_total=counters.get("jobs_dead_total", 0),
            retries_total=counters.get("retries_total", 0),
            queue_depth_pending=queue_depths.get("PENDING", 0),
            queue_depth_running=queue_depths.get("RUNNING", 0),
        )
    
    def reset(self):
        """Reset all counters to zero."""
        with self._lock:
            for key in self._counters:
                self._counters[key] = 0
