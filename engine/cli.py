"""
Command-line interface for the job engine.
"""

import json
import os
import sys
import time
import uuid
from datetime import datetime
from pathlib import Path

import click

from engine.handlers import create_default_registry
from engine.metrics import Metrics
from engine.models import Job, JobState
from engine.observability import setup_logging, get_logger
from engine.storage import Storage
from engine.worker import WorkerPool


logger = get_logger(__name__)


@click.group()
@click.option('--json', 'use_json', is_flag=True, help='Output JSON structured logs')
@click.option('--db-path', default='job_engine.db', help='Path to SQLite database')
@click.pass_context
def cli(ctx, use_json, db_path):
    """Job Engine - Local job processing system."""
    ctx.ensure_object(dict)
    ctx.obj['use_json'] = use_json
    ctx.obj['db_path'] = db_path
    
    # Setup logging based on flag
    setup_logging(use_json=use_json)


@cli.command()
@click.option('--type', 'job_type', required=True, help='Job type')
@click.option('--payload', type=click.File('r'), help='JSON payload file')
@click.option('--payload-json', help='JSON payload as string')
@click.option('--max-attempts', type=int, default=5, help='Maximum retry attempts')
@click.pass_context
def submit(ctx, job_type, payload, payload_json, max_attempts):
    """Submit a single job."""
    storage = Storage(ctx.obj['db_path'])
    
    # Parse payload
    if payload:
        payload_data = json.load(payload)
    elif payload_json:
        payload_data = json.loads(payload_json)
    else:
        payload_data = {}
    
    # Create job
    job_id = str(uuid.uuid4())
    now = time.time()
    
    job = Job(
        job_id=job_id,
        type=job_type,
        payload=payload_data,
        state=JobState.PENDING,
        attempt=0,
        max_attempts=max_attempts,
        created_at=now,
        updated_at=now,
        next_run_at=now,
    )
    
    storage.create_job(job)
    
    click.echo(f"Job submitted: {job_id}")
    
    if not ctx.obj['use_json']:
        click.echo(f"  Type: {job_type}")
        click.echo(f"  Max attempts: {max_attempts}")
        click.echo(f"  Payload: {json.dumps(payload_data)}")


@cli.command()
@click.argument('directory', type=click.Path(exists=True))
@click.option('--max-attempts', type=int, default=5, help='Maximum retry attempts')
@click.pass_context
def submit_batch(ctx, directory, max_attempts):
    """Submit all JSON files in a directory as jobs."""
    storage = Storage(ctx.obj['db_path'])
    directory_path = Path(directory)
    
    json_files = list(directory_path.glob('*.json'))
    
    if not json_files:
        click.echo(f"No JSON files found in {directory}")
        return
    
    submitted = 0
    failed = 0
    
    for json_file in json_files:
        try:
            with open(json_file, 'r') as f:
                data = json.load(f)
            
            # Expect format: {"type": "job_type", "payload": {...}}
            job_type = data.get('type')
            payload_data = data.get('payload', {})
            
            if not job_type:
                click.echo(f"Skipping {json_file.name}: missing 'type' field")
                failed += 1
                continue
            
            # Create job
            job_id = str(uuid.uuid4())
            now = time.time()
            
            job = Job(
                job_id=job_id,
                type=job_type,
                payload=payload_data,
                state=JobState.PENDING,
                attempt=0,
                max_attempts=max_attempts,
                created_at=now,
                updated_at=now,
                next_run_at=now,
            )
            
            storage.create_job(job)
            submitted += 1
            
            if not ctx.obj['use_json']:
                click.echo(f"✓ {json_file.name} → {job_id} ({job_type})")
        
        except Exception as e:
            click.echo(f"✗ {json_file.name}: {str(e)}")
            failed += 1
    
    click.echo(f"\nSubmitted: {submitted}, Failed: {failed}")


@cli.command()
@click.option('--workers', default=4, type=int, help='Number of worker threads')
@click.pass_context
def run(ctx, workers):
    """Start the worker pool. Automatically recovers expired leases."""
    storage = Storage(ctx.obj['db_path'])
    handlers = create_default_registry()
    metrics = Metrics()
    
    logger.info(f"Starting job engine with {workers} workers")
    
    pool = WorkerPool(
        num_workers=workers,
        storage=storage,
        handlers=handlers,
        metrics=metrics,
    )
    
    pool.start()
    
    # Wait for interrupt
    pool.wait()


@cli.command()
@click.pass_context
def status(ctx):
    """Show system status."""
    storage = Storage(ctx.obj['db_path'])
    
    # Get queue depths
    queue_depths = storage.get_queue_depths()
    
    # Get counts by state
    all_jobs = storage.get_all_jobs()
    state_counts = {}
    for job in all_jobs:
        state = job.state.value
        state_counts[state] = state_counts.get(state, 0) + 1
    
    if ctx.obj['use_json']:
        output = {
            "queue_depths": queue_depths,
            "state_counts": state_counts,
            "total_jobs": len(all_jobs),
        }
        click.echo(json.dumps(output, indent=2))
    else:
        click.echo("=== Job Engine Status ===")
        click.echo(f"\nTotal jobs: {len(all_jobs)}")
        click.echo("\nJobs by state:")
        for state in ["PENDING", "LEASED", "RUNNING", "SUCCEEDED", "FAILED", "DEAD"]:
            count = state_counts.get(state, 0)
            click.echo(f"  {state:12} {count:>6}")
        
        click.echo(f"\nCurrent queue depths:")
        click.echo(f"  Pending:     {queue_depths.get('PENDING', 0):>6}")
        click.echo(f"  Running:     {queue_depths.get('RUNNING', 0):>6}")


@cli.command()
@click.pass_context
def metrics(ctx):
    """Display current metrics."""
    storage = Storage(ctx.obj['db_path'])
    
    # Note: Metrics are in-memory per worker pool run
    # Here we can only show queue depths from database
    queue_depths = storage.get_queue_depths()
    
    # Get terminal state counts
    all_jobs = storage.get_all_jobs()
    succeeded = sum(1 for j in all_jobs if j.state == JobState.SUCCEEDED)
    dead = sum(1 for j in all_jobs if j.state == JobState.DEAD)
    
    if ctx.obj['use_json']:
        output = {
            "queue_depth_pending": queue_depths.get("PENDING", 0),
            "queue_depth_running": queue_depths.get("RUNNING", 0),
            "jobs_succeeded_total": succeeded,
            "jobs_dead_total": dead,
        }
        click.echo(json.dumps(output, indent=2))
    else:
        click.echo("=== Metrics ===")
        click.echo(f"\nQueue Depths:")
        click.echo(f"  queue_depth_pending    {queue_depths.get('PENDING', 0):>10}")
        click.echo(f"  queue_depth_running    {queue_depths.get('RUNNING', 0):>10}")
        click.echo(f"\nTerminal States:")
        click.echo(f"  jobs_succeeded_total   {succeeded:>10}")
        click.echo(f"  jobs_dead_total        {dead:>10}")
        click.echo(f"\nNote: In-memory counters (retries, failed) are only available during 'run' command")


@cli.command()
@click.argument('job_id')
@click.pass_context
def show(ctx, job_id):
    """Show job details and event history."""
    storage = Storage(ctx.obj['db_path'])
    
    job = storage.get_job(job_id)
    if not job:
        click.echo(f"Job not found: {job_id}")
        sys.exit(1)
    
    events = storage.get_job_events(job_id)
    
    if ctx.obj['use_json']:
        output = {
            "job": job.to_dict(),
            "events": [e.to_dict() for e in events],
        }
        click.echo(json.dumps(output, indent=2))
    else:
        click.echo("=== Job Details ===")
        click.echo(f"ID:              {job.job_id}")
        click.echo(f"Type:            {job.type}")
        click.echo(f"State:           {job.state.value}")
        click.echo(f"Attempt:         {job.attempt}/{job.max_attempts}")
        click.echo(f"Created:         {_format_timestamp(job.created_at)}")
        click.echo(f"Updated:         {_format_timestamp(job.updated_at)}")
        click.echo(f"Next run:        {_format_timestamp(job.next_run_at)}")
        
        if job.lease_owner:
            click.echo(f"Lease owner:     {job.lease_owner}")
            click.echo(f"Lease expires:   {_format_timestamp(job.lease_expires_at)}")
        
        click.echo(f"Payload:         {json.dumps(job.payload, indent=17)[1:]}")
        
        if job.last_error:
            click.echo(f"\nLast error:")
            click.echo(f"  {job.last_error}")
        
        click.echo(f"\n=== Event History ({len(events)} events) ===")
        for event in events:
            timestamp_str = _format_timestamp(event.timestamp)
            transition = f"{event.from_state or '?'} → {event.to_state}"
            
            parts = [f"[{timestamp_str}]", transition]
            
            if event.worker_id:
                parts.append(f"worker={event.worker_id}")
            if event.attempt is not None:
                parts.append(f"attempt={event.attempt}")
            if event.duration_ms is not None:
                parts.append(f"duration={event.duration_ms}ms")
            if event.error:
                parts.append(f"error={event.error[:50]}...")
            
            click.echo("  " + " ".join(parts))


@cli.command()
@click.pass_context
def recover(ctx):
    """Manually recover jobs with expired leases."""
    storage = Storage(ctx.obj['db_path'])
    
    logger.info("Recovering expired leases...")
    recovered = storage.recover_expired_leases()
    
    click.echo(f"Recovered {recovered} jobs with expired leases")


def _format_timestamp(ts: float | None) -> str:
    """Format timestamp as human-readable string."""
    if ts is None:
        return "N/A"
    dt = datetime.fromtimestamp(ts)
    return dt.strftime("%Y-%m-%d %H:%M:%S")


if __name__ == '__main__':
    cli()
