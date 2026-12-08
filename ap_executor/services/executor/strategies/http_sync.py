"""Strategy for operators exposing a single synchronous HTTP execute endpoint."""
from typing import Any, Dict, Optional

import httpx

from ap_executor.services.auth import TokenProvider
from ap_executor.services.executor.errors import OperatorExecutionError
from ap_executor.services.executor.execution_handle import ExecutionHandle
from ap_executor.services.executor.strategies._auth_request import authorized_request
from ap_executor.services.executor.strategies.http_async_polling import TERMINAL_FAILURE
from ap_executor.services.operator_resolver.manifest import OperatorManifest
from ap_executor.services.operator_resolver.registry import ServiceInstance


class HttpSyncExecutionStrategy:
    """Calls ``execution.endpoint`` and returns the response body as the operator's output."""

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
        if resp.is_error:
            raise OperatorExecutionError(
                manifest.operator, f"HTTP {resp.status_code}: {resp.text}")

        body = resp.json()
        # Same convention as the async strategy: a 2xx whose body reports a failed
        # status is the operator's answer, not a transport blip, so it is a failed
        # result rather than an exception (which Dapr would retry).
        if isinstance(body, dict) and body.get("status") in TERMINAL_FAILURE:
            return ExecutionHandle(done=True, success=False, output=body,
                                   error=str(body.get("error") or body.get("message") or body))
        return ExecutionHandle(done=True, success=True, output=body)

    async def poll(
        self,
        http: httpx.AsyncClient,
        handle: ExecutionHandle,
        *,
        token_provider: Optional[TokenProvider] = None,
    ) -> ExecutionHandle:
        return handle
