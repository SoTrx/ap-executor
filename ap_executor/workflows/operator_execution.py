"""Dapr Workflow activities – the only place operator discovery/invocation I/O happens.

Orchestrator functions must be deterministic (no direct I/O), so the Consul
lookup, manifest fetch, and the operator's own HTTP call all live here.
Doing the registry lookup fresh on every activity attempt also means a
Dapr-driven retry re-resolves the operator via Consul, self-healing if the
previously-picked instance died mid-attempt.
"""
from typing import Any, Callable, Dict, Optional

import httpx
from dapr.ext.workflow import WorkflowActivityContext

from ap_executor.domain.ap_instance import AP_GRAPH_INPUT_KEYS
from ap_executor.services.auth import TokenProvider
from ap_executor.services.datasets import (
    DatasetCatalog,
    DatasetError,
    MomaDatasetCatalog,
    bind_datasets,
    requires_dataset,
)
from ap_executor.services.executor.errors import OperatorExecutionError
from ap_executor.services.executor.execution import OperatorInvocationInput
from ap_executor.services.executor.execution_handle import ExecutionHandle
from ap_executor.services.executor.strategies import OperatorExecutionStrategy
from ap_executor.services.executor.strategies.factory import ExecutionStrategyFactory
from ap_executor.services.operator_resolver import OperatorResolver
from ap_executor.services.operator_resolver.factory import default_operator_resolver
from ap_executor.services.operator_resolver.manifest import OperatorManifest
from ap_executor.workflows.runtime import wfr


def _filter_inputs(raw_inputs: Dict[str, Any], manifest: OperatorManifest) -> Dict[str, Any]:
    filtered: Dict[str, Any] = {}
    for spec in manifest.inputs:
        if raw_inputs.get(spec.name) is not None:
            filtered[spec.name] = raw_inputs[spec.name]
        elif spec.required and spec.default is None:
            raise OperatorExecutionError(
                manifest.operator, f"missing required input '{spec.name}'")
        else:
            filtered[spec.name] = spec.default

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
        [httpx.AsyncClient], OperatorResolver] = default_operator_resolver,
    execution_strategy_factory: Callable[[
        str, str], OperatorExecutionStrategy] = ExecutionStrategyFactory.create,
    token_provider_factory: Callable[[],
                                     Optional[TokenProvider]] = TokenProvider.from_env,
    dataset_catalog_factory: Callable[
        [httpx.AsyncClient, Optional[TokenProvider]], DatasetCatalog] = MomaDatasetCatalog.from_env,
) -> dict:
    """
    Resolve an operator via Consul, fetch its manifest, and start its invocation.
    Parameters:
        ctx: Dapr workflow activity context (unused)
        inp: OperatorInvocationInput containing operator name, version, and inputs
        http_client_factory: Factory for an httpx.AsyncClient (default: httpx.AsyncClient)
        operator_resolver_factory: Factory for an OperatorResolver (default: Consul + HTTP manifest fetch)
        execution_strategy_factory: Factory for an OperatorExecutionStrategy (default: ExecutionStrategyFactory.create)
        token_provider_factory: Factory for a TokenProvider, or None when the executor
            has no OIDC credentials configured (default: TokenProvider.from_env)
        dataset_catalog_factory: Factory for the DatasetCatalog that dataset-bound
            inputs are filled from (default: moma-management, from the environment)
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

        # An operator that asks for a bearer token the executor cannot mint must
        # fail loudly here rather than emitting a 401 that reads like its own fault.
        if resolved.manifest.execution.auth == "bearer" and token_provider is None:
            raise OperatorExecutionError(
                resolved.manifest.operator,
                "requires a bearer token but the executor has no OIDC credentials configured",
            )

        # Inputs the manifest binds to a dataset get its connection, which the
        # AP itself does not carry (services/datasets). Done here rather than in
        # the workflow so the credentials never enter Dapr's workflow history.
        inputs = inp.inputs
        if inp.datasets and requires_dataset(resolved.manifest):
            try:
                inputs = await bind_datasets(
                    inputs, resolved.manifest, inp.datasets,
                    dataset_catalog_factory(http, token_provider),
                )
            except DatasetError as e:
                raise OperatorExecutionError(resolved.manifest.operator, str(e)) from e

        # If healthy instance are found, filter the inputs to only those the manifest declares
        # and find the way the operator wants to be invoked (execution mode + protocol)
        payload = _filter_inputs(inputs, resolved.manifest)
        execution_strategy = execution_strategy_factory(
            resolved.manifest.execution.mode,
            resolved.manifest.execution.protocol
        )

        # Start the operator invocation and return an execution handle to the orchestrator
        handle = await execution_strategy.start(
            http, resolved.instance, resolved.manifest, payload,
            token_provider=token_provider,
        )
        handle.execution_mode = resolved.manifest.execution.mode
        handle.execution_protocol = resolved.manifest.execution.protocol
        handle.auth = resolved.manifest.execution.auth
        handle.service_instance = f"{resolved.instance.address}:{resolved.instance.port}"

        return handle.model_dump(mode="json")


@wfr.activity(name="poll_operator")
async def poll_operator_activity(
    ctx: WorkflowActivityContext,
    handle: ExecutionHandle,
    *,
    http_client_factory: Callable[[], httpx.AsyncClient] = httpx.AsyncClient,
    execution_strategy_factory: Callable[[
        str, str], OperatorExecutionStrategy] = ExecutionStrategyFactory.create,
    token_provider_factory: Callable[[],
                                     Optional[TokenProvider]] = TokenProvider.from_env,
) -> dict:
    """
    Check the status of a previously started async operator invocation.
    Parameters:
        ctx: Dapr workflow activity context (unused)
        handle: ExecutionHandle containing the operator invocation details
        http_client_factory: Factory for an httpx.AsyncClient (default: httpx.AsyncClient)
        execution_strategy_factory: Factory for an OperatorExecutionStrategy (default: ExecutionStrategyFactory.create)
        token_provider_factory: Factory for a TokenProvider, or None when the executor
            has no OIDC credentials configured (default: TokenProvider.from_env)
    Returns:
        Polling result as a dict, to be passed back to the orchestrator
    """
    token_provider = token_provider_factory()

    async with http_client_factory() as http:
        # Use the execution mode + protocol from the handle to get the right
        # strategy to poll the operator
        strategy = execution_strategy_factory(
            handle.execution_mode,
            handle.execution_protocol
        )
        result = await strategy.poll(http, handle, token_provider=token_provider)

        return result.model_dump(mode="json")
