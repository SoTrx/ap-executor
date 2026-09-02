"""Strategy for operators exposing a single synchronous HTTP execute endpoint."""
from typing import Any, Dict, Optional

import httpx

from ap_executor.services.auth import TokenProvider
from ap_executor.services.executor.errors import OperatorExecutionError
from ap_executor.services.executor.execution_handle import ExecutionHandle
from ap_executor.services.executor.strategies._auth_request import authorized_request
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

        return ExecutionHandle(done=True, success=True, output=resp.json())

    async def poll(
        self,
        http: httpx.AsyncClient,
        handle: ExecutionHandle,
        *,
        token_provider: Optional[TokenProvider] = None,
    ) -> ExecutionHandle:
        return handle
