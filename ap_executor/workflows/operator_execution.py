"""Dapr Workflow activities – the only place operator discovery/invocation I/O happens.

Orchestrator functions must be deterministic (no direct I/O), so the Consul
lookup, manifest fetch, and the operator's own HTTP call all live here.
Doing the registry lookup fresh on every activity attempt also means a
Dapr-driven retry re-resolves the operator via Consul, self-healing if the
previously-picked instance died mid-attempt.
"""
from typing import Any, Callable, Dict, List, Optional

import httpx
from dapr.ext.workflow import WorkflowActivityContext

from ap_executor.domain.ap_instance import AP_GRAPH_INPUT_KEYS
from ap_executor.domain.data_types import accepts
from ap_executor.services.auth import TokenProvider
from ap_executor.services.executor.execution import OperatorInvocationInput
from ap_executor.services.executor.execution_handle import ExecutionHandle
from ap_executor.services.executor.strategies import strategy_for
from ap_executor.services.executor.strategies.strategy import failed
from ap_executor.services.operator_resolver import OperatorManifest, OperatorResolver
from ap_executor.workflows.runtime import wfr


def _missing_inputs(raw_inputs: Dict[str, Any], manifest: OperatorManifest) -> List[str]:
    """Declared inputs that are required, have no default, and got no value."""
    return [spec.name for spec in manifest.inputs
            if raw_inputs.get(spec.name) is None and spec.required and spec.default is None]


def _bind_data_nodes(
    inputs: Dict[str, Any], manifest: OperatorManifest, data_nodes: List[Dict[str, Any]]
) -> Dict[str, Any]:
    """Give each data node to the declared input of its type, or of a parent type.

    ``RelationalDatabase -input-> Text to SQL`` fills Text to SQL's input of
    type ``RelationalDatabase``, or of type ``StructuredData``, with the whole node. A node no input is typed
    for is not sent (Explain SQL reads its database from ``nodes`` instead).
    Like a mapped edge, the node wins over a value the caller sent.

    Raises:
        ValueError: if several nodes fit the same input: the AP would have to
            say which one, and an unmapped edge cannot.
    """
    bound = dict(inputs)
    for spec in manifest.inputs:
        # shortcut: two inputs of the same type both get the same node; telling
        # them apart needs a mapping on the edge, which no operator needs yet.
        fits = [node for node in data_nodes if accepts(spec.type, node.get("labels", []))]
        if len(fits) > 1:
            ids = ", ".join(str(node.get("id")) for node in fits)
            raise ValueError(f"input '{spec.name}' ({spec.type}) is fed by several nodes: {ids}")
        if fits:
            bound[spec.name] = fits[0]
    return bound


def _filter_inputs(raw_inputs: Dict[str, Any], manifest: OperatorManifest) -> Dict[str, Any]:
    """The declared inputs (value or default), plus undeclared ones if the manifest asks."""
    filtered: Dict[str, Any] = {
        spec.name: raw_inputs[spec.name] if raw_inputs.get(spec.name) is not None else spec.default
        for spec in manifest.inputs
    }

    if manifest.additional_inputs:
        for name, value in raw_inputs.items():
            if name not in filtered and name not in AP_GRAPH_INPUT_KEYS:
                filtered[name] = value

    return filtered


@wfr.activity(name="execute_operator")
async def execute_operator_activity(
    ctx: WorkflowActivityContext,
    inp: OperatorInvocationInput,
    *,
    http_client_factory: Callable[[], httpx.AsyncClient] = httpx.AsyncClient,
    operator_resolver_factory: Callable[
        [httpx.AsyncClient], OperatorResolver] = OperatorResolver.from_env,
    token_provider_factory: Callable[[],
                                     Optional[TokenProvider]] = TokenProvider.from_env,
) -> dict:
    """
    Resolve an operator via Consul, fetch its manifest, and start its invocation.
    Parameters:
        ctx: Dapr workflow activity context (unused)
        inp: OperatorInvocationInput containing operator name, version, and inputs
        http_client_factory: Factory for an httpx.AsyncClient (default: httpx.AsyncClient)
        operator_resolver_factory: Factory for an OperatorResolver (default: Consul, from the environment)
        token_provider_factory: Factory for a TokenProvider, or None when the executor
            has no OIDC credentials configured (default: TokenProvider.from_env)
    Returns:
        ExecutionHandle as a dict, to be passed back to the orchestrator for polling
    """
    token_provider = token_provider_factory()

    async with http_client_factory() as http:
        # First, find out if the operator is registered and healthy, and fetch its manifest
        resolved = await (
            operator_resolver_factory(http)
            .resolve(inp.operator_name, inp.operator_version)
        )

        manifest = resolved.manifest
        # Failures no retry can heal are returned, not raised: Dapr would
        # otherwise send the same call three times before reporting it.
        # An operator that asks for a bearer token the executor cannot mint must
        # fail here rather than emitting a 401 that reads like its own fault.
        if manifest.execution.auth == "bearer" and token_provider is None:
            return _stamp(failed(
                "requires a bearer token but the executor has no OIDC credentials configured"),
                resolved)

        # Only the manifest knows the input types a data node can fill.
        try:
            inputs = _bind_data_nodes(inp.inputs, manifest, inp.data_nodes)
        except ValueError as e:
            return _stamp(failed(str(e)), resolved)

        missing = _missing_inputs(inputs, manifest)
        if missing:
            return _stamp(failed(f"missing required input(s): {', '.join(missing)}"), resolved)

        # Call the operator the way its manifest says (execution mode + protocol)
        # and hand the result, or the job to poll, back to the workflow.
        strategy = strategy_for(manifest.execution.mode, manifest.execution.protocol)
        handle = await strategy.start(
            http, resolved.instance, manifest, _filter_inputs(inputs, manifest),
            token_provider=token_provider,
        )
        return _stamp(handle, resolved)


def _stamp(handle: ExecutionHandle, resolved) -> dict:
    """Record which instance served the call, and how, for the result and the poll activity."""
    execution = resolved.manifest.execution
    handle.execution_mode = execution.mode
    handle.execution_protocol = execution.protocol
    handle.auth = execution.auth
    handle.service_instance = f"{resolved.instance.address}:{resolved.instance.port}"
    return handle.model_dump(mode="json")


@wfr.activity(name="poll_operator")
async def poll_operator_activity(
    ctx: WorkflowActivityContext,
    handle: ExecutionHandle,
    *,
    http_client_factory: Callable[[], httpx.AsyncClient] = httpx.AsyncClient,
    token_provider_factory: Callable[[],
                                     Optional[TokenProvider]] = TokenProvider.from_env,
) -> dict:
    """
    Check the status of a previously started async operator invocation.
    Parameters:
        ctx: Dapr workflow activity context (unused)
        handle: ExecutionHandle containing the operator invocation details
        http_client_factory: Factory for an httpx.AsyncClient (default: httpx.AsyncClient)
        token_provider_factory: Factory for a TokenProvider, or None when the executor
            has no OIDC credentials configured (default: TokenProvider.from_env)
    Returns:
        Polling result as a dict, to be passed back to the orchestrator
    """
    token_provider = token_provider_factory()

    async with http_client_factory() as http:
        strategy = strategy_for(handle.execution_mode, handle.execution_protocol)
        result = await strategy.poll(http, handle, token_provider=token_provider)

        return result.model_dump(mode="json")
