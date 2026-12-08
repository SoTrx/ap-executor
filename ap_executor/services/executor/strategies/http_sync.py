"""Strategy for operators exposing a single synchronous HTTP execute endpoint."""
from typing import Any, Dict, Optional

import httpx

from ap_executor.services.auth import TokenProvider
from ap_executor.services.executor.execution_handle import ExecutionHandle
from ap_executor.services.executor.strategies._auth_request import authorized_request
from ap_executor.services.executor.strategies.strategy import (
    TERMINAL_FAILURE,
    failed,
    json_object,
    status_of,
)
from ap_executor.services.operator_resolver import OperatorManifest, ServiceInstance


class HttpSyncExecutionStrategy:
    """Calls ``execution.endpoint``; the JSON object it answers is the operator's output."""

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
            f"{instance.base_url}{spec.endpoint}",
            auth=spec.auth,
            token_provider=token_provider,
            json=inputs,
            timeout=spec.timeout_seconds,
        )
        body = json_object(manifest.operator, resp)
        if isinstance(body, ExecutionHandle):
            return body
        # Same convention as the async strategy: a 2xx whose body reports a failed
        # status is the operator's answer, not a transport blip.
        if status_of(body) in TERMINAL_FAILURE:
            return failed(str(body.get("error") or body.get("message") or body), output=body)
        return ExecutionHandle(done=True, success=True, output=body)

    async def poll(
        self,
        http: httpx.AsyncClient,
        handle: ExecutionHandle,
        *,
        token_provider: Optional[TokenProvider] = None,
    ) -> ExecutionHandle:
        return handle
