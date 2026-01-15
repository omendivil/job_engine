"""
Unit tests for storage layer.
"""

import os
import tempfile
import threading
import time
import uuid

import pytest

from engine.models import Job, JobState
from engine.storage import Storage


@pytest.fixture
def storage():
    """Create a temporary in-memory database for testing."""
    with tempfile.NamedTemporaryFile(delete=False, suffix=".db") as f:
        db_path = f.name
    
    storage = Storage(db_path)
    yield storage
    
    # Cleanup
    try:
        os.unlink(db_path)
    except:
        pass


def create_test_job(job_id=None, state=JobState.PENDING):
    """Create a test job."""
    now = time.time()
    return Job(
        job_id=job_id or str(uuid.uuid4()),
        type="test_job",
        payload={"test": "data"},
        state=state,
        attempt=0,
        max_attempts=5,
        created_at=now,
        updated_at=now,
        next_run_at=now,
    )


class TestJobCreation:
    def test_create_job(self, storage):
        """Test creating a job."""
        job = create_test_job()
        storage.create_job(job)
        
        retrieved = storage.get_job(job.job_id)
        assert retrieved is not None
        assert retrieved.job_id == job.job_id
        assert retrieved.type == job.type
        assert retrieved.state == JobState.PENDING
        assert retrieved.payload == {"test": "data"}
    
    def test_create_job_logs_event(self, storage):
        """Test that creating a job logs an event."""
        job = create_test_job()
        storage.create_job(job)
        
        events = storage.get_job_events(job.job_id)
        assert len(events) == 1
        assert events[0].to_state == "PENDING"


class TestAtomicLeasing:
    def test_lease_next_job(self, storage):
        """Test leasing a job."""
        job = create_test_job()
        storage.create_job(job)
        
        leased = storage.lease_next_job("worker-1")
        assert leased is not None
        assert leased.job_id == job.job_id
        assert leased.state == JobState.LEASED
        assert leased.lease_owner == "worker-1"
        assert leased.lease_expires_at is not None
    
    def test_lease_no_jobs_available(self, storage):
        """Test leasing when no jobs are available."""
        leased = storage.lease_next_job("worker-1")
        assert leased is None
    
    def test_lease_respects_next_run_at(self, storage):
        """Test that jobs scheduled for future are not leased."""
        job = create_test_job()
        job.next_run_at = time.time() + 3600  # 1 hour in future
        storage.create_job(job)
        
        leased = storage.lease_next_job("worker-1")
        assert leased is None
    
    def test_lease_orders_by_next_run_at(self, storage):
        """Test that jobs are leased in order of next_run_at."""
        now = time.time()
        
        job1 = create_test_job()
        job1.next_run_at = now + 10
        storage.create_job(job1)
        
        job2 = create_test_job()
        job2.next_run_at = now
        storage.create_job(job2)
        
        leased = storage.lease_next_job("worker-1")
        assert leased.job_id == job2.job_id
    
    def test_concurrent_lease_no_double_assignment(self, storage):
        """Test that concurrent workers don't lease the same job."""
        # Create a single job
        job = create_test_job()
        storage.create_job(job)
        
        leased_jobs = []
        errors = []
        
        def lease_job(worker_id):
            try:
                leased = storage.lease_next_job(worker_id)
                leased_jobs.append((worker_id, leased))
            except Exception as e:
                errors.append(e)
        
        # Start multiple threads trying to lease simultaneously
        threads = []
        for i in range(10):
            thread = threading.Thread(target=lease_job, args=(f"worker-{i}",))
            threads.append(thread)
        
        for thread in threads:
            thread.start()
        
        for thread in threads:
            thread.join()
        
        # Check that only one worker got the job
        successful_leases = [job for worker, job in leased_jobs if job is not None]
        assert len(successful_leases) == 1
        assert len(errors) == 0
    
    def test_lease_logs_event(self, storage):
        """Test that leasing logs an event."""
        job = create_test_job()
        storage.create_job(job)
        
        storage.lease_next_job("worker-1")
        
        events = storage.get_job_events(job.job_id)
        assert len(events) == 2  # Create + Lease
        assert events[1].to_state == "LEASED"
        assert events[1].worker_id == "worker-1"


class TestStateTransitions:
    def test_transition_to_running(self, storage):
        """Test transitioning a job to RUNNING."""
        job = create_test_job()
        storage.create_job(job)
        storage.lease_next_job("worker-1")
        
        storage.transition_job(
            job_id=job.job_id,
            to_state=JobState.RUNNING,
            worker_id="worker-1",
            attempt=1,
        )
        
        retrieved = storage.get_job(job.job_id)
        assert retrieved.state == JobState.RUNNING
    
    def test_transition_to_succeeded(self, storage):
        """Test transitioning a job to SUCCEEDED."""
        job = create_test_job()
        storage.create_job(job)
        
        storage.transition_job(
            job_id=job.job_id,
            to_state=JobState.SUCCEEDED,
            worker_id="worker-1",
            duration_ms=100,
        )
        
        retrieved = storage.get_job(job.job_id)
        assert retrieved.state == JobState.SUCCEEDED
        assert retrieved.lease_owner is None
        assert retrieved.lease_expires_at is None
    
    def test_transition_to_failed_with_error(self, storage):
        """Test transitioning a job to FAILED with error."""
        job = create_test_job()
        storage.create_job(job)
        
        storage.transition_job(
            job_id=job.job_id,
            to_state=JobState.FAILED,
            worker_id="worker-1",
            attempt=1,
            last_error="Test error",
        )
        
        retrieved = storage.get_job(job.job_id)
        assert retrieved.state == JobState.FAILED
        assert retrieved.last_error == "Test error"
    
    def test_transition_to_pending_for_retry(self, storage):
        """Test transitioning a failed job back to PENDING for retry."""
        job = create_test_job()
        storage.create_job(job)
        
        next_run_at = time.time() + 10
        storage.transition_job(
            job_id=job.job_id,
            to_state=JobState.PENDING,
            attempt=1,
            next_run_at=next_run_at,
        )
        
        retrieved = storage.get_job(job.job_id)
        assert retrieved.state == JobState.PENDING
        assert retrieved.attempt == 1
        assert retrieved.next_run_at == next_run_at
        assert retrieved.lease_owner is None
    
    def test_transition_to_dead(self, storage):
        """Test transitioning a job to DEAD."""
        job = create_test_job()
        storage.create_job(job)
        
        storage.transition_job(
            job_id=job.job_id,
            to_state=JobState.DEAD,
            last_error="Max attempts reached",
        )
        
        retrieved = storage.get_job(job.job_id)
        assert retrieved.state == JobState.DEAD
        assert retrieved.lease_owner is None


class TestExpiredLeaseRecovery:
    def test_recover_expired_leases(self, storage):
        """Test recovering jobs with expired leases."""
        job = create_test_job()
        storage.create_job(job)
        
        # Lease with very short TTL
        leased = storage.lease_next_job("worker-1", lease_ttl=0)
        assert leased.state == JobState.LEASED
        
        # Wait for lease to expire
        time.sleep(0.1)
        
        # Recover
        recovered = storage.recover_expired_leases()
        assert recovered == 1
        
        # Check job is back to PENDING
        retrieved = storage.get_job(job.job_id)
        assert retrieved.state == JobState.PENDING
        assert retrieved.lease_owner is None
        assert retrieved.lease_expires_at is None
    
    def test_recover_only_expired_leases(self, storage):
        """Test that only expired leases are recovered."""
        job1 = create_test_job()
        storage.create_job(job1)
        
        job2 = create_test_job()
        storage.create_job(job2)
        
        # Lease job1 with short TTL, job2 with long TTL
        storage.lease_next_job("worker-1", lease_ttl=0)
        storage.lease_next_job("worker-2", lease_ttl=3600)
        
        time.sleep(0.1)
        
        recovered = storage.recover_expired_leases()
        assert recovered == 1
        
        # Check job1 is PENDING, job2 is still LEASED
        job1_retrieved = storage.get_job(job1.job_id)
        job2_retrieved = storage.get_job(job2.job_id)
        
        assert job1_retrieved.state == JobState.PENDING
        assert job2_retrieved.state == JobState.LEASED
    
    def test_recover_logs_events(self, storage):
        """Test that recovery logs events."""
        job = create_test_job()
        storage.create_job(job)
        storage.lease_next_job("worker-1", lease_ttl=0)
        
        time.sleep(0.1)
        storage.recover_expired_leases()
        
        events = storage.get_job_events(job.job_id)
        # Create + Lease + Recovery
        assert len(events) == 3
        assert "expired" in events[2].error.lower()


class TestQueueDepths:
    def test_get_queue_depths(self, storage):
        """Test getting queue depths."""
        # Create pending job
        pending_job1 = create_test_job(state=JobState.PENDING)
        storage.create_job(pending_job1)
        
        pending_job2 = create_test_job(state=JobState.PENDING)
        storage.create_job(pending_job2)
        
        # Create and transition one to RUNNING
        running_job = create_test_job(state=JobState.PENDING)
        storage.create_job(running_job)
        storage.lease_next_job("worker-1")
        storage.transition_job(running_job.job_id, JobState.RUNNING, worker_id="worker-1")
        
        # Create and transition one to SUCCEEDED (should not count)
        succeeded_job = create_test_job(state=JobState.PENDING)
        storage.create_job(succeeded_job)
        leased = storage.lease_next_job("worker-2")
        storage.transition_job(leased.job_id, JobState.SUCCEEDED)
        
        depths = storage.get_queue_depths()
        assert depths["PENDING"] == 1  # pending_job2 (pending_job1 was leased for running_job)
        assert depths["RUNNING"] == 1


class TestJobEvents:
    def test_get_job_events_ordered(self, storage):
        """Test that events are returned in chronological order."""
        job = create_test_job()
        storage.create_job(job)
        
        time.sleep(0.01)
        storage.lease_next_job("worker-1")
        
        time.sleep(0.01)
        storage.transition_job(job.job_id, JobState.RUNNING, worker_id="worker-1")
        
        events = storage.get_job_events(job.job_id)
        assert len(events) == 3
        assert events[0].to_state == "PENDING"
        assert events[1].to_state == "LEASED"
        assert events[2].to_state == "RUNNING"
        
        # Verify chronological order
        for i in range(len(events) - 1):
            assert events[i].timestamp <= events[i + 1].timestamp
