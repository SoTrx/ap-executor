"""Strategy for operators exposing an async start+poll job pattern over HTTP."""
from typing import Any, Dict, Optional

import httpx

from ap_executor.services.auth import TokenProvider
from ap_executor.services.executor.execution_handle import ExecutionHandle
from ap_executor.services.executor.strategies._auth_request import authorized_request
from ap_executor.services.executor.strategies.strategy import (
    TERMINAL_FAILURE,
    TERMINAL_SUCCESS,
    failed,
    json_object,
    status_of,
)
from ap_executor.services.operator_resolver import OperatorManifest, ServiceInstance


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
        body = json_object(manifest.operator, resp)
        if isinstance(body, ExecutionHandle):
            return body
        if spec.id_field not in body:
            return failed(f"the start response has no '{spec.id_field}' field (got: {sorted(body)})")
        job_id = body[spec.id_field]
        poll_endpoint = f"{instance.base_url}{spec.poll_endpoint.format(id=job_id)}"

        return ExecutionHandle(
            done=False, poll_endpoint=poll_endpoint, auth=spec.auth,
            max_duration_seconds=spec.max_duration_seconds)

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
        body = json_object(f"poll {handle.poll_endpoint}", resp)
        if isinstance(body, ExecutionHandle):
            return handle.model_copy(update=body.model_dump(include={"done", "success", "error"}))

        status = status_of(body)
        if status in TERMINAL_SUCCESS:
            result = body.get("result")
            if not isinstance(result, dict):
                return handle.model_copy(update={
                    "done": True, "error": f"'result' must be a JSON object, got {type(result).__name__}"})
            return handle.model_copy(update={"done": True, "success": True, "output": result})
        if status in TERMINAL_FAILURE:
            return handle.model_copy(update={
                "done": True, "success": False,
                "error": str(body.get("error") or body.get("message") or body)})
        # Still running; the workflow ends the wait at max_duration_seconds and
        # reports the last status it saw, so an unknown word is visible.
        return handle.model_copy(update={"last_status": status})
