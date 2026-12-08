"""Tests for per-operator bearer auth (change 4): the manifest declares
``execution.auth``, the executor supplies the token from its own OIDC_* env.
"""
import base64
import json
import time

import httpx
import pytest

from ap_executor.services.auth import TokenProvider
from ap_executor.services.executor.execution import OperatorInvocationInput
from ap_executor.services.executor.strategies.http_async_polling import (
    HttpAsyncPollingExecutionStrategy,
)
from ap_executor.services.operator_resolver import OperatorManifest, ServiceInstance
from ap_executor.workflows.operator_execution import execute_operator_activity

ASYNC_MANIFEST = {
    "manifest_version": "0.1.0",
    "operator": "Secure Async Op",
    "version": "1.0.0",
    "execution": {
        "mode": "async", "protocol": "http",
        "start_endpoint": "/jobs", "poll_endpoint": "/jobs/{id}",
    },
}
INSTANCE = ServiceInstance(service_id="x", service_name="secure-async-op",
                           address="10.0.0.9", port=8080)


def _client(handler) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


def _bearer_manifest() -> OperatorManifest:
    return OperatorManifest.model_validate(
        {**ASYNC_MANIFEST, "execution": {**ASYNC_MANIFEST["execution"], "auth": "bearer"}}
    )


def _jwt(exp: float) -> str:
    def seg(obj: dict) -> str:
        return base64.urlsafe_b64encode(json.dumps(obj).encode()).rstrip(b"=").decode()
    return f"{seg({'alg': 'none'})}.{seg({'exp': exp})}.sig"


class _StubProvider:
    """Records how it was asked for a token; always returns the same string."""

    def __init__(self, token: str = "tok-abc") -> None:
        self.token_value = token
        self.calls: list[bool] = []

    async def token(self, *, force_refresh: bool = False) -> str:
        self.calls.append(force_refresh)
        return self.token_value


# --- manifest default -------------------------------------------------------

def test_manifest_auth_defaults_to_none():
    manifest = OperatorManifest.model_validate(ASYNC_MANIFEST)
    assert manifest.execution.auth == "none"


# --- strategy wiring ------------------------------------------------------

@pytest.mark.asyncio
async def test_auth_none_sends_no_authorization_header():
    """Regression guard: an operator declaring no auth gets an unauthenticated call."""
    seen: list[httpx.Headers] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.headers)
        if request.url.path == "/jobs":
            return httpx.Response(200, json={"id": "job-1"})
        return httpx.Response(200, json={"status": "done", "result": {"ok": 1}})

    manifest = OperatorManifest.model_validate(ASYNC_MANIFEST)
    provider = _StubProvider()
    strategy = HttpAsyncPollingExecutionStrategy()
    async with _client(handler) as http:
        handle = await strategy.start(http, INSTANCE, manifest, {}, token_provider=provider)
        await strategy.poll(http, handle, token_provider=provider)

    assert all("authorization" not in h for h in seen)
    assert provider.calls == []  # provider never consulted for auth: none


@pytest.mark.asyncio
async def test_auth_bearer_sends_token_on_start_and_poll():
    seen: list[str | None] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.headers.get("authorization"))
        if request.url.path == "/jobs":
            return httpx.Response(200, json={"id": "job-1"})
        return httpx.Response(200, json={"status": "done", "result": {"ok": 1}})

    manifest = _bearer_manifest()
    provider = _StubProvider("tok-abc")
    strategy = HttpAsyncPollingExecutionStrategy()
    async with _client(handler) as http:
        handle = await strategy.start(http, INSTANCE, manifest, {}, token_provider=provider)
        assert handle.auth == "bearer"
        await strategy.poll(http, handle, token_provider=provider)

    assert seen == ["Bearer tok-abc", "Bearer tok-abc"]


@pytest.mark.asyncio
async def test_operator_401_triggers_one_refresh_then_fails():
    attempts = []

    def handler(request: httpx.Request) -> httpx.Response:
        attempts.append(request.headers.get("authorization"))
        return httpx.Response(401, text="unauthorized")

    manifest = _bearer_manifest()
    provider = _StubProvider("tok-abc")
    strategy = HttpAsyncPollingExecutionStrategy()
    async with _client(handler) as http:
        handle = await strategy.start(http, INSTANCE, manifest, {}, token_provider=provider)

    assert handle.done is True and handle.success is False   # a 4xx is not retried
    assert handle.error == "HTTP 401: unauthorized"

    assert provider.calls == [False, True]   # one normal fetch, exactly one forced refresh
    assert len(attempts) == 2                # one retry, then give up


# --- TokenProvider caching / refresh ------------------------------------

@pytest.mark.asyncio
async def test_token_is_cached_and_expiry_triggers_one_refresh():
    refreshes = []

    def handler(request: httpx.Request) -> httpx.Response:
        refreshes.append(1)
        assert request.url.path == "/token"
        body = dict(x.split("=", 1) for x in request.content.decode().split("&"))
        assert body["grant_type"] == "client_credentials"
        return httpx.Response(200, json={"access_token": _jwt(time.time() + 3600), "expires_in": 3600})

    provider = TokenProvider(
        "http://keycloak/token", "executor", "s3cret",
        http_factory=lambda: _client(handler),
    )

    first = await provider.token()
    assert await provider.token() == first
    assert len(refreshes) == 1                    # cached, no second network call

    provider._expires_at = time.time() - 1        # simulate the token expiring
    await provider.token()
    assert len(refreshes) == 2                    # exactly one refresh for the expiry
    await provider.token()
    assert len(refreshes) == 2                    # fresh again


@pytest.mark.asyncio
async def test_token_provider_raises_on_token_endpoint_error():
    provider = TokenProvider(
        "http://keycloak/token", "executor", "s3cret",
        http_factory=lambda: _client(lambda r: httpx.Response(503, text="down")),
    )
    with pytest.raises(Exception):
        await provider.token()


# --- from_env / fail-fast ----------------------------------------------

def test_from_env_returns_none_without_full_credentials():
    assert TokenProvider.from_env({}) is None
    assert TokenProvider.from_env({"OIDC_TOKEN_URL": "http://kc/token"}) is None


def test_from_env_builds_provider_with_scope_default():
    provider = TokenProvider.from_env({
        "OIDC_TOKEN_URL": "http://kc/token",
        "OIDC_CLIENT_ID": "executor",
        "OIDC_CLIENT_SECRET": "s3cret",
    })
    assert isinstance(provider, TokenProvider)
    assert provider._scope == "datagems"


class _FakeResolved:
    def __init__(self, manifest: OperatorManifest, instance: ServiceInstance) -> None:
        self.manifest = manifest
        self.instance = instance


class _FakeResolver:
    def __init__(self, resolved: _FakeResolved) -> None:
        self._resolved = resolved

    async def resolve(self, name: str, version):
        return self._resolved


async def _run_activity(manifest: OperatorManifest, inputs: dict) -> dict:
    """The real execute activity, with a resolver that returns ``manifest`` and
    an operator that must never be called."""
    def handler(request: httpx.Request) -> httpx.Response:
        raise AssertionError("the operator must not be called")

    inp = OperatorInvocationInput(
        operator_id="x", operator_name=manifest.operator,
        operator_labels=["Operator"], inputs=inputs,
    )
    return await execute_operator_activity.__wrapped__(
        None, inp,
        http_client_factory=lambda: _client(handler),
        operator_resolver_factory=lambda http: _FakeResolver(_FakeResolved(manifest, INSTANCE)),
        token_provider_factory=lambda: None,
    )


@pytest.mark.asyncio
async def test_bearer_without_credentials_fails_at_once():
    """auth: bearer + no configured OIDC creds -> a failed result naming the cause, not a 401."""
    handle = await _run_activity(_bearer_manifest(), {})

    assert handle["done"] is True and handle["success"] is False
    assert "OIDC credentials" in handle["error"]
    assert handle["service_instance"] == "10.0.0.9:8080"


@pytest.mark.asyncio
async def test_missing_required_input_fails_at_once():
    manifest = OperatorManifest.model_validate({
        **ASYNC_MANIFEST,
        "inputs": [{"name": "nl", "type": "string", "required": True, "default": None}],
    })
    handle = await _run_activity(manifest, {"other": 1})

    assert handle["done"] is True and handle["success"] is False
    assert handle["error"] == "missing required input(s): nl"
