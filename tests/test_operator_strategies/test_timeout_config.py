"""The per-call HTTP timeout is manifest-configurable via
``execution.timeout_seconds``, defaulting to the previously hardcoded 30.0 so
existing manifests are byte-identical in behaviour.
"""
import httpx
import pytest

from ap_executor.services.executor.strategies.http_async_polling import (
    HttpAsyncPollingExecutionStrategy,
)
from ap_executor.services.executor.strategies.http_sync import HttpSyncExecutionStrategy
from ap_executor.services.operator_resolver.manifest import OperatorManifest
from ap_executor.services.operator_resolver.registry import ServiceInstance

SYNC_MANIFEST = {
    "manifest_version": "0.1.0", "operator": "Text to SQL", "version": "1.0.0",
    "execution": {"mode": "sync", "protocol": "http", "endpoint": "/execute"},
}
ASYNC_MANIFEST = {
    "manifest_version": "0.1.0", "operator": "Long Op", "version": "1.0.0",
    "execution": {
        "mode": "async", "protocol": "http",
        "start_endpoint": "/jobs", "poll_endpoint": "/jobs/{id}",
    },
}
INSTANCE = ServiceInstance(service_id="x", service_name="op", address="10.0.0.9", port=8080)


def _client(handler) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


# --- manifest schema -----------------------------------------------------

def test_sync_timeout_defaults_to_30():
    manifest = OperatorManifest.model_validate(SYNC_MANIFEST)
    assert manifest.execution.timeout_seconds == 30.0


def test_async_timeout_defaults_to_30():
    manifest = OperatorManifest.model_validate(ASYNC_MANIFEST)
    assert manifest.execution.timeout_seconds == 30.0


def test_sync_timeout_is_overridable():
    manifest = OperatorManifest.model_validate(
        {**SYNC_MANIFEST, "execution": {**SYNC_MANIFEST["execution"], "timeout_seconds": 90}}
    )
    assert manifest.execution.timeout_seconds == 90.0


# --- strategy wiring ---------------------------------------------------

@pytest.mark.asyncio
async def test_sync_strategy_applies_manifest_timeout():
    seen: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.extensions["timeout"]["read"])
        return httpx.Response(200, json={"query": "SELECT 1"})

    manifest = OperatorManifest.model_validate(
        {**SYNC_MANIFEST, "execution": {**SYNC_MANIFEST["execution"], "timeout_seconds": 90}}
    )
    async with _client(handler) as http:
        await HttpSyncExecutionStrategy().start(http, INSTANCE, manifest, {})

    assert seen == [90.0]


@pytest.mark.asyncio
async def test_sync_strategy_defaults_to_30_when_unset():
    seen: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.extensions["timeout"]["read"])
        return httpx.Response(200, json={"query": "SELECT 1"})

    manifest = OperatorManifest.model_validate(SYNC_MANIFEST)
    async with _client(handler) as http:
        await HttpSyncExecutionStrategy().start(http, INSTANCE, manifest, {})

    assert seen == [30.0]


@pytest.mark.asyncio
async def test_async_start_applies_manifest_timeout():
    seen: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.extensions["timeout"]["read"])
        return httpx.Response(200, json={"id": "job-1"})

    manifest = OperatorManifest.model_validate(
        {**ASYNC_MANIFEST, "execution": {**ASYNC_MANIFEST["execution"], "timeout_seconds": 75}}
    )
    async with _client(handler) as http:
        await HttpAsyncPollingExecutionStrategy().start(http, INSTANCE, manifest, {})

    assert seen == [75.0]
