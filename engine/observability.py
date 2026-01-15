"""
Structured logging with dual output modes (human-readable and JSON).
"""

import json
import logging
import sys
import time
from typing import Any, Dict, Optional


# ANSI color codes
class Colors:
    RESET = "\033[0m"
    BLUE = "\033[94m"
    GREEN = "\033[92m"
    YELLOW = "\033[93m"
    RED = "\033[91m"
    CYAN = "\033[96m"
    MAGENTA = "\033[95m"
    GRAY = "\033[90m"


class StructuredFormatter(logging.Formatter):
    """
    Custom formatter supporting both JSON and human-readable output.
    """
    
    def __init__(self, use_json: bool = False):
        super().__init__()
        self.use_json = use_json
    
    def format(self, record: logging.LogRecord) -> str:
        """Format log record based on output mode."""
        
        # Extract structured fields from record
        log_data = {
            "timestamp": time.time(),
            "level": record.levelname,
            "message": record.getMessage(),
        }
        
        # Add extra fields if present
        for field in ["job_id", "worker_id", "transition", "attempt", 
                      "duration_ms", "error", "state", "job_type", "count"]:
            if hasattr(record, field):
                log_data[field] = getattr(record, field)
        
        if self.use_json:
            return json.dumps(log_data)
        else:
            return self._format_human(log_data)
    
    def _format_human(self, data: Dict[str, Any]) -> str:
        """Format log data as human-readable colored output."""
        level = data["level"]
        message = data["message"]
        
        # Color based on level
        color_map = {
            "DEBUG": Colors.GRAY,
            "INFO": Colors.BLUE,
            "WARNING": Colors.YELLOW,
            "ERROR": Colors.RED,
            "CRITICAL": Colors.RED,
        }
        
        color = color_map.get(level, Colors.RESET)
        
        # Format timestamp
        timestamp_str = time.strftime("%H:%M:%S", time.localtime(data["timestamp"]))
        
        # Build output string
        parts = [
            f"{Colors.GRAY}{timestamp_str}{Colors.RESET}",
            f"{color}[{level}]{Colors.RESET}",
            message,
        ]
        
        # Add structured fields
        fields = []
        for key, value in data.items():
            if key not in ["timestamp", "level", "message"]:
                if key == "job_id":
                    # Truncate job IDs for readability
                    value = str(value)[:8] + "..." if len(str(value)) > 8 else value
                    fields.append(f"{Colors.CYAN}{key}{Colors.RESET}={value}")
                elif key == "worker_id":
                    fields.append(f"{Colors.MAGENTA}{key}{Colors.RESET}={value}")
                elif key == "transition":
                    fields.append(f"{Colors.GREEN}{key}{Colors.RESET}={value}")
                elif key == "error":
                    fields.append(f"{Colors.RED}{key}{Colors.RESET}={value}")
                else:
                    fields.append(f"{key}={value}")
        
        if fields:
            parts.append(" ".join(fields))
        
        return " ".join(parts)


def setup_logging(use_json: bool = False, level: int = logging.INFO):
    """
    Configure logging with structured formatter.
    
    Args:
        use_json: If True, output JSON logs; otherwise human-readable
        level: Logging level (default: INFO)
    """
    # Remove existing handlers
    root_logger = logging.getLogger()
    for handler in root_logger.handlers[:]:
        root_logger.removeHandler(handler)
    
    # Create console handler
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(StructuredFormatter(use_json=use_json))
    
    # Configure root logger
    root_logger.addHandler(handler)
    root_logger.setLevel(level)


def get_logger(name: str) -> logging.Logger:
    """Get a logger instance."""
    return logging.getLogger(name)


# Convenience function for structured logging
def log_job_event(
    logger: logging.Logger,
    level: str,
    message: str,
    job_id: Optional[str] = None,
    worker_id: Optional[str] = None,
    transition: Optional[str] = None,
    attempt: Optional[int] = None,
    duration_ms: Optional[int] = None,
    error: Optional[str] = None,
    job_type: Optional[str] = None,
    **kwargs
):
    """
    Log a structured job event.
    
    Args:
        logger: Logger instance
        level: Log level (INFO, WARNING, ERROR, etc.)
        message: Human-readable message
        job_id: Job identifier
        worker_id: Worker identifier
        transition: State transition (e.g., "PENDING->LEASED")
        attempt: Attempt number
        duration_ms: Execution duration in milliseconds
        error: Error message
        job_type: Job type
        **kwargs: Additional fields
    """
    log_func = getattr(logger, level.lower())
    
    extra = {}
    if job_id:
        extra["job_id"] = job_id
    if worker_id:
        extra["worker_id"] = worker_id
    if transition:
        extra["transition"] = transition
    if attempt is not None:
        extra["attempt"] = attempt
    if duration_ms is not None:
        extra["duration_ms"] = duration_ms
    if error:
        extra["error"] = error
    if job_type:
        extra["job_type"] = job_type
    
    extra.update(kwargs)
    
    log_func(message, extra=extra)
