"""Strategy for operators exposing an async start+poll job pattern over HTTP."""
from typing import Any, Dict, Optional

import httpx

from ap_executor.services.auth import TokenProvider
from ap_executor.services.executor.errors import OperatorExecutionError
from ap_executor.services.executor.execution_handle import ExecutionHandle
from ap_executor.services.executor.strategies._auth_request import authorized_request
from ap_executor.services.operator_resolver.manifest import OperatorManifest
from ap_executor.services.operator_resolver.registry import ServiceInstance

_TERMINAL_SUCCESS = {"done", "completed", "success"}
# "failure" is Celery's spelling, which ap-explanation surfaces verbatim. An
# unrecognised status is not a slow failure - ap_execution.py polls with no
# deadline - so an omission here is an infinite loop.
_TERMINAL_FAILURE = {"error", "failed", "failure"}


class HttpAsyncPollingExecutionStrategy:
    """Starts a job via ``execution.start_endpoint`` and tracks it via ``execution.poll_endpoint``."""

    async def start(
        self,
        http: httpx.AsyncClient,
        instance: ServiceInstance,
        manifest: OperatorManifest,
        inputs: Dict[str, Any],
        *,
        token_provider: Optional[TokenProvider] = None,
    ) -> ExecutionHandle:
        spec = manifest.execution
        resp = await authorized_request(
            http,
            "POST",
            f"{instance.base_url}{spec.start_endpoint}",
            auth=spec.auth,
            token_provider=token_provider,
            json=inputs,
            timeout=spec.timeout_seconds,
        )
        if resp.is_error:
            raise OperatorExecutionError(
                manifest.operator, f"HTTP {resp.status_code}: {resp.text}")

        body = resp.json()
        if spec.id_field not in body:
            raise OperatorExecutionError(
                manifest.operator,
                f"start response has no '{spec.id_field}' field (got: {sorted(body)})",
            )
        job_id = body[spec.id_field]
        poll_endpoint = f"{instance.base_url}{spec.poll_endpoint.format(id=job_id)}"

        return ExecutionHandle(done=False, poll_endpoint=poll_endpoint, auth=spec.auth)

    async def poll(
        self,
        http: httpx.AsyncClient,
        handle: ExecutionHandle,
        *,
        token_provider: Optional[TokenProvider] = None,
    ) -> ExecutionHandle:

        resp = await authorized_request(
            http,
            "GET",
            handle.poll_endpoint,
            auth=handle.auth,
            token_provider=token_provider,
            timeout=10.0,
        )
        resp.raise_for_status()
        body = resp.json()

        status = body.get("status")
        if status in _TERMINAL_SUCCESS:
            return handle.model_copy(update={"done": True, "success": True, "output": body.get("result")})
        if status in _TERMINAL_FAILURE:
            return handle.model_copy(update={"done": True, "success": False, "error": body.get("error")})

        return handle
