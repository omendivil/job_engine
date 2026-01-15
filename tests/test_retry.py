"""
Unit tests for retry policy.
"""

import time

import pytest

from engine.models import Job, JobState
from engine.retry import RetryPolicy


def create_test_job(attempt=0, max_attempts=5):
    """Create a test job."""
    now = time.time()
    return Job(
        job_id="test-123",
        type="test_job",
        payload={},
        state=JobState.RUNNING,
        attempt=attempt,
        max_attempts=max_attempts,
        created_at=now,
        updated_at=now,
        next_run_at=now,
    )


class TestBackoffCalculation:
    def test_first_retry_backoff(self):
        """Test backoff for first retry (attempt 1)."""
        policy = RetryPolicy(base_delay=2.0, jitter=0.0)
        
        # First retry: 2 * 2^0 = 2 seconds
        delay = policy.calculate_backoff(attempt=1)
        assert delay == 2.0
    
    def test_exponential_growth(self):
        """Test exponential backoff growth."""
        policy = RetryPolicy(base_delay=2.0, jitter=0.0)
        
        # Attempt 1: 2 * 2^0 = 2
        # Attempt 2: 2 * 2^1 = 4
        # Attempt 3: 2 * 2^2 = 8
        # Attempt 4: 2 * 2^3 = 16
        
        assert policy.calculate_backoff(1) == 2.0
        assert policy.calculate_backoff(2) == 4.0
        assert policy.calculate_backoff(3) == 8.0
        assert policy.calculate_backoff(4) == 16.0
    
    def test_max_delay_cap(self):
        """Test that backoff is capped at max_delay."""
        policy = RetryPolicy(base_delay=2.0, max_delay=10.0, jitter=0.0)
        
        # Without cap, attempt 10 would be 2 * 2^9 = 1024
        # Should be capped at 10
        delay = policy.calculate_backoff(10)
        assert delay == 10.0
    
    def test_jitter_adds_randomness(self):
        """Test that jitter adds randomness to backoff."""
        policy = RetryPolicy(base_delay=2.0, jitter=1.0)
        
        delays = [policy.calculate_backoff(1) for _ in range(100)]
        
        # All delays should be between 2.0 and 3.0
        assert all(2.0 <= d <= 3.0 for d in delays)
        
        # There should be variation (not all the same)
        assert len(set(delays)) > 1


class TestShouldRetry:
    def test_should_retry_when_attempts_remain(self):
        """Test that jobs with attempts remaining should retry."""
        policy = RetryPolicy()
        
        job = create_test_job(attempt=3, max_attempts=5)
        assert policy.should_retry(job) is True
    
    def test_should_not_retry_at_max_attempts(self):
        """Test that jobs at max attempts should not retry."""
        policy = RetryPolicy()
        
        job = create_test_job(attempt=5, max_attempts=5)
        assert policy.should_retry(job) is False
    
    def test_should_not_retry_beyond_max_attempts(self):
        """Test that jobs beyond max attempts should not retry."""
        policy = RetryPolicy()
        
        job = create_test_job(attempt=6, max_attempts=5)
        assert policy.should_retry(job) is False


class TestNextStateAndRunTime:
    def test_retry_returns_pending_state(self):
        """Test that retriable jobs return PENDING state."""
        policy = RetryPolicy()
        
        job = create_test_job(attempt=2, max_attempts=5)
        next_state, next_run_at, next_attempt = policy.get_next_state_and_run_time(
            job, "Test error"
        )
        
        assert next_state == JobState.PENDING
        assert next_attempt == 3
        assert next_run_at > time.time()
    
    def test_max_attempts_returns_dead_state(self):
        """Test that jobs at max attempts return DEAD state."""
        policy = RetryPolicy()
        
        # Job with attempt=5, max=5 should go to DEAD (5 < 5 is False)
        job = create_test_job(attempt=5, max_attempts=5)
        next_state, next_run_at, next_attempt = policy.get_next_state_and_run_time(
            job, "Test error"
        )
        
        assert next_state == JobState.DEAD
        assert next_attempt == 6
    
    def test_backoff_delay_applied(self):
        """Test that backoff delay is applied to next_run_at."""
        policy = RetryPolicy(base_delay=2.0, jitter=0.0)
        
        job = create_test_job(attempt=0, max_attempts=5)
        now = time.time()
        
        next_state, next_run_at, next_attempt = policy.get_next_state_and_run_time(
            job, "Test error"
        )
        
        # First retry should be ~2 seconds from now
        delay = next_run_at - now
        assert 1.9 <= delay <= 2.1  # Allow small timing variance


class TestCustomRetryPolicy:
    def test_custom_base_delay(self):
        """Test custom base delay configuration."""
        policy = RetryPolicy(base_delay=5.0, jitter=0.0)
        
        delay = policy.calculate_backoff(1)
        assert delay == 5.0
    
    def test_custom_max_delay(self):
        """Test custom max delay configuration."""
        policy = RetryPolicy(base_delay=2.0, max_delay=5.0, jitter=0.0)
        
        # Attempt 3 would be 8 seconds, should cap at 5
        delay = policy.calculate_backoff(3)
        assert delay == 5.0
    
    def test_custom_jitter(self):
        """Test custom jitter configuration."""
        policy = RetryPolicy(base_delay=2.0, jitter=3.0)
        
        delay = policy.calculate_backoff(1)
        assert 2.0 <= delay <= 5.0
