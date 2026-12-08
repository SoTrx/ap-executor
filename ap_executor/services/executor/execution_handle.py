"""Execution-handle model for tracking a single operator invocation."""
from typing import Any, Dict, Optional

from pydantic import BaseModel


class ExecutionHandle(BaseModel):
    """Tracks the in-flight/completed state of a single operator invocation.

    It travels between the workflow and its activities, so it carries what the
    poll activity needs without the manifest: endpoint, mode, protocol, auth.
    """
    # Whether the invocation has finished (successfully or not)
    done: bool
    # Whether it finished successfully (if done)
    success: bool = False
    # The operator's output (if done)
    output: Optional[Dict[str, Any]] = None
    # The error message (if done and failed)
    error: Optional[str] = None

    # Async operators only: the poll URL, how long the workflow keeps polling,
    # and the last non-terminal status seen (reported if the wait runs out)
    poll_endpoint: Optional[str] = None
    max_duration_seconds: Optional[float] = None
    last_status: Optional[str] = None
    # The manifest's execution mode ("sync"/"async") and protocol ("http")
    execution_mode: Optional[str] = None
    execution_protocol: Optional[str] = None
    # The manifest's auth ("none"/"bearer"), for the poll activity
    auth: str = "none"
    # The instance that served the call, e.g. "10.42.0.7:8000"
    service_instance: Optional[str] = None
