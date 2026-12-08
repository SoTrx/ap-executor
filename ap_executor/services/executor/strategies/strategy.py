"""What every execution strategy does, and the rules both HTTP strategies share.

An operator's manifest declares how it must be invoked (execution mode +
protocol). Its strategy turns a generic ``start``/``poll`` into those calls.
Polling cadence is NOT owned by the strategy: the workflow decides when to call
``poll`` again, so a slow operator never ties up a call for its whole duration.

Errors follow one rule. What a retry can heal (a 5xx, a dropped connection) is
raised, and Dapr retries the activity. What it cannot (a 4xx other than 408/429, a body that is not
a JSON object, a missing job id, a failed status) is returned as a failed
handle, so the run reports it at once instead of sending the same call again.
"""
from typing import Any, Dict, Optional, Protocol

import httpx

from ap_executor.services.auth import TokenProvider
from ap_executor.services.executor.errors import OperatorExecutionError
from ap_executor.services.executor.execution_handle import ExecutionHandle
from ap_executor.services.operator_resolver import OperatorManifest, ServiceInstance

# Status words, compared lower-cased. "failure" is Celery's spelling, which
# ap-explanation surfaces verbatim.
TERMINAL_SUCCESS = {"done", "completed", "success"}
TERMINAL_FAILURE = {"error", "failed", "failure"}


class OperatorExecutionStrategy(Protocol):
    """Invokes an operator implementation according to its manifest's declared execution mode."""

    async def start(
        self,
        http: httpx.AsyncClient,
        instance: ServiceInstance,
        manifest: OperatorManifest,
        inputs: Dict[str, Any],
        *,
        token_provider: Optional[TokenProvider] = None,
    ) -> ExecutionHandle:
        """Kick off the operator invocation. May return an already-terminal handle.

        ``token_provider`` mints the bearer token for operators whose manifest
        declares ``execution.auth: bearer``; it is ignored for ``auth: none``.
        """
        ...

    async def poll(
        self,
        http: httpx.AsyncClient,
        handle: ExecutionHandle,
        *,
        token_provider: Optional[TokenProvider] = None,
    ) -> ExecutionHandle:
        """Check the status of a previously started invocation. Called until ``handle.done``."""
        ...


def status_of(body: Dict[str, Any]) -> str:
    """The body's ``status``, lower-cased: ``"SUCCESS"`` and ``"success"`` mean the same."""
    return str(body.get("status") or "").lower()


def failed(error: str, output: Optional[Dict[str, Any]] = None) -> ExecutionHandle:
    """A finished, failed invocation: reported as is, never retried."""
    return ExecutionHandle(done=True, success=False, output=output, error=error)


def json_object(operator: str, resp: httpx.Response) -> Dict[str, Any] | ExecutionHandle:
    """The response's JSON object, or a failed handle saying why there is none.

    A 5xx, 408 or 429 is raised (a retry may heal it); any other 4xx, a non-JSON body or a JSON value
    that is not an object fails the invocation.
    """
    # 408 and 429 are 4xx, but waiting heals them (a rate-limited LLM backend).
    if resp.status_code >= 500 or resp.status_code in (408, 429):
        raise OperatorExecutionError(operator, f"HTTP {resp.status_code}: {resp.text[:500]}")
    if resp.is_error:
        return failed(f"HTTP {resp.status_code}: {resp.text[:500]}")
    try:
        body = resp.json()
    except ValueError:
        return failed(f"the response is not JSON: {resp.text[:200]!r}")
    if not isinstance(body, dict):
        return failed(f"the response must be a JSON object, got {type(body).__name__}")
    return body
