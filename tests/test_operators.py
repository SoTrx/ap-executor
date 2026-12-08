"""Unit tests for operator discovery (Consul), contract (manifest), and execution strategies."""
import httpx
import pytest
import yaml

from ap_executor.services.executor.errors import OperatorExecutionError
from ap_executor.services.executor.strategies import strategy_for
from ap_executor.services.executor.strategies.http_async_polling import (
    HttpAsyncPollingExecutionStrategy,
)
from ap_executor.services.executor.strategies.http_sync import HttpSyncExecutionStrategy
from ap_executor.services.operator_resolver import (
    OperatorManifest,
    OperatorNotFoundError,
    OperatorResolver,
    ServiceInstance,
    consul_service_name,
    fetch_manifest,
)

CONSUL_ADDR = "http://consul.test:8500"


def _client(handler) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


# --- Consul lookup ------------------------------------------------------------

def test_consul_service_name():
    assert consul_service_name("Text to SQL") == "text-to-sql"
    assert consul_service_name("  Weird__Name!!") == "weird-name"


@pytest.mark.asyncio
async def test_resolve_operator_returns_healthy_instance():
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/v1/health/service/text-to-sql"
        assert request.url.params["passing"] == "true"
        return httpx.Response(200, json=[
            {
                "Service": {"ID": "text-to-sql-1", "Service": "text-to-sql",
                            "Address": "10.0.0.4", "Port": 8080, "Meta": {"version": "1.0.0"}},
                "Node": {"Address": "10.0.0.4"},
            }
        ])

    async with _client(handler) as http:
        resolver = OperatorResolver(http, CONSUL_ADDR)
        instance = await resolver.find_instance("Text to SQL")

    assert instance == ServiceInstance(
        service_id="text-to-sql-1", service_name="text-to-sql",
        address="10.0.0.4", port=8080, meta={"version": "1.0.0"},
    )
    assert instance.base_url == "http://10.0.0.4:8080"


@pytest.mark.asyncio
async def test_resolve_operator_filters_by_version():
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.params["filter"] == 'Service.Meta.version == "2.0.0"'
        return httpx.Response(200, json=[
            {"Service": {"ID": "x", "Service": "text-to-sql", "Address": "10.0.0.5",
                         "Port": 80, "Meta": {}}, "Node": {"Address": "10.0.0.5"}}
        ])

    async with _client(handler) as http:
        resolver = OperatorResolver(http, CONSUL_ADDR)
        await resolver.find_instance("Text to SQL", version="2.0.0")


@pytest.mark.asyncio
async def test_resolve_operator_raises_when_no_healthy_instance():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=[])

    async with _client(handler) as http:
        resolver = OperatorResolver(http, CONSUL_ADDR)
        with pytest.raises(OperatorNotFoundError) as exc:
            await resolver.find_instance("Unknown Operator")
    assert "'unknown-operator'" in str(exc.value)
    assert "'Unknown Operator'" in str(exc.value)


@pytest.mark.asyncio
async def test_find_instance_says_when_only_the_version_filter_failed():
    def handler(request: httpx.Request) -> httpx.Response:
        if "filter" in request.url.params:
            return httpx.Response(200, json=[])
        return httpx.Response(200, json=[
            {"Service": {"ID": "x", "Service": "text-to-sql", "Address": "10.0.0.5",
                         "Port": 80, "Meta": {}}, "Node": {"Address": "10.0.0.5"}}
        ])

    async with _client(handler) as http:
        with pytest.raises(OperatorNotFoundError) as exc:
            await OperatorResolver(http, CONSUL_ADDR).find_instance("Text to SQL", "2.0.0")
    assert "Meta.version == '2.0.0'" in str(exc.value)
    assert "1 healthy instance(s) exist without that version" in str(exc.value)


@pytest.mark.asyncio
async def test_find_instance_rejects_a_version_that_would_break_the_consul_filter():
    def handler(request: httpx.Request) -> httpx.Response:
        raise AssertionError("Consul must not be queried")

    async with _client(handler) as http:
        with pytest.raises(OperatorNotFoundError, match="invalid version"):
            await OperatorResolver(http, CONSUL_ADDR).find_instance("Text to SQL", '1" or 1 == 1')


@pytest.mark.asyncio
async def test_resolve_bundles_instance_and_manifest():
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/health/service/text-to-sql":
            return httpx.Response(200, json=[
                {"Service": {"ID": "x", "Service": "text-to-sql", "Address": "10.0.0.5",
                             "Port": 8080, "Meta": {}}, "Node": {"Address": "10.0.0.5"}}
            ])
        assert str(request.url) == "http://10.0.0.5:8080/.well-known/operator.yaml"
        return httpx.Response(200, text=yaml.safe_dump(SYNC_MANIFEST_JSON))

    async with _client(handler) as http:
        resolved = await OperatorResolver(http, CONSUL_ADDR).resolve("Text to SQL")
    assert resolved.instance.base_url == "http://10.0.0.5:8080"
    assert resolved.manifest.operator == "Text to SQL"


# --- manifest -------------------------------------------------------------

SYNC_MANIFEST_JSON = {
    "manifest_version": "0.1.0",
    "operator": "Text to SQL",
    "version": "1.0.0",
    "execution": {"mode": "sync", "protocol": "http", "endpoint": "/execute"},
}

ASYNC_MANIFEST_JSON = {
    "manifest_version": "0.1.0",
    "operator": "Long Running Op",
    "version": "1.0.0",
    "execution": {
        "mode": "async", "protocol": "http",
        "start_endpoint": "/jobs", "poll_endpoint": "/jobs/{id}",
    },
}


@pytest.mark.asyncio
async def test_fetch_manifest_parses_sync_spec():
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/.well-known/operator.yaml"
        return httpx.Response(200, text=yaml.safe_dump(SYNC_MANIFEST_JSON), headers={"content-type": "application/yaml"})

    instance = ServiceInstance(service_id="x", service_name="text-to-sql",
                               address="10.0.0.4", port=8080)
    async with _client(handler) as http:
        manifest = await fetch_manifest(http, instance.base_url)

    assert manifest.execution.mode == "sync"
    assert manifest.execution.endpoint == "/execute"


@pytest.mark.asyncio
async def test_fetch_manifest_parses_async_spec():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, text=yaml.safe_dump(ASYNC_MANIFEST_JSON), headers={"content-type": "application/yaml"})

    instance = ServiceInstance(service_id="x", service_name="long-running-op",
                               address="10.0.0.4", port=8080)
    async with _client(handler) as http:
        manifest = await fetch_manifest(http, instance.base_url)

    assert manifest.execution.mode == "async"
    assert manifest.execution.poll_endpoint == "/jobs/{id}"


# --- execution strategies ----------------------------------------------------

@pytest.mark.asyncio
async def test_http_sync_strategy_start_success():
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/execute"
        return httpx.Response(200, json={"query": "SELECT 1"})

    manifest = OperatorManifest.model_validate(SYNC_MANIFEST_JSON)
    instance = ServiceInstance(service_id="x", service_name="text-to-sql",
                               address="10.0.0.4", port=8080)
    strategy = HttpSyncExecutionStrategy()
    async with _client(handler) as http:
        handle = await strategy.start(http, instance, manifest, {"nl": "count rows"})

    assert handle.done is True
    assert handle.success is True
    assert handle.output == {"query": "SELECT 1"}


@pytest.mark.asyncio
async def test_http_sync_strategy_start_error_raises():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500, text="boom")

    manifest = OperatorManifest.model_validate(SYNC_MANIFEST_JSON)
    instance = ServiceInstance(service_id="x", service_name="text-to-sql",
                               address="10.0.0.4", port=8080)
    strategy = HttpSyncExecutionStrategy()
    async with _client(handler) as http:
        with pytest.raises(OperatorExecutionError):
            await strategy.start(http, instance, manifest, {})


@pytest.mark.asyncio
@pytest.mark.parametrize("body", [
    {"status": "error", "error": "unknown topic"},
    # in-dataset-discovery's soft failures carry their reason in `message`.
    {"status": "error", "message": "unknown topic", "sql_query": ""},
])
async def test_http_sync_strategy_error_status_in_200_body_is_a_failed_result(body):
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=body)

    manifest = OperatorManifest.model_validate(SYNC_MANIFEST_JSON)
    instance = ServiceInstance(service_id="x", service_name="text-to-sql",
                               address="10.0.0.4", port=8080)
    async with _client(handler) as http:
        handle = await HttpSyncExecutionStrategy().start(http, instance, manifest, {})

    assert handle.done is True
    assert handle.success is False
    assert handle.error == "unknown topic"


@pytest.mark.asyncio
async def test_http_async_polling_strategy_start_then_poll_to_completion():
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.path)
        if request.url.path == "/jobs":
            return httpx.Response(200, json={"id": "job-1"})
        if len(calls) == 2:
            return httpx.Response(200, json={"status": "running"})
        return httpx.Response(200, json={"status": "done", "result": {"rows": 42}})

    manifest = OperatorManifest.model_validate(ASYNC_MANIFEST_JSON)
    instance = ServiceInstance(service_id="x", service_name="long-running-op",
                               address="10.0.0.4", port=8080)
    strategy = HttpAsyncPollingExecutionStrategy()
    async with _client(handler) as http:
        handle = await strategy.start(http, instance, manifest, {})
        assert handle.done is False
        assert handle.poll_endpoint == "http://10.0.0.4:8080/jobs/job-1"

        handle = await strategy.poll(http, handle)
        assert handle.done is False

        handle = await strategy.poll(http, handle)
        assert handle.done is True
        assert handle.success is True
        assert handle.output == {"rows": 42}


@pytest.mark.asyncio
async def test_http_async_start_defaults_to_id_field():
    """No ``id_field`` in the manifest -> the job id is read from ``id``."""
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"id": "job-1"})

    manifest = OperatorManifest.model_validate(ASYNC_MANIFEST_JSON)
    assert manifest.execution.id_field == "id"
    instance = ServiceInstance(service_id="x", service_name="long-running-op",
                               address="10.0.0.4", port=8080)
    async with _client(handler) as http:
        handle = await HttpAsyncPollingExecutionStrategy().start(http, instance, manifest, {})
    assert handle.poll_endpoint == "http://10.0.0.4:8080/jobs/job-1"


@pytest.mark.asyncio
async def test_http_async_start_honours_configured_id_field():
    """``id_field: task_id`` -> the job id is read from ``task_id``."""
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(202, json={"task_id": "abc-123", "status": "pending"})

    manifest = OperatorManifest.model_validate(
        {**ASYNC_MANIFEST_JSON, "execution": {**ASYNC_MANIFEST_JSON["execution"], "id_field": "task_id"}}
    )
    instance = ServiceInstance(service_id="x", service_name="long-running-op",
                               address="10.0.0.4", port=8080)
    async with _client(handler) as http:
        handle = await HttpAsyncPollingExecutionStrategy().start(http, instance, manifest, {})
    assert handle.poll_endpoint == "http://10.0.0.4:8080/jobs/abc-123"


@pytest.mark.asyncio
async def test_http_async_start_missing_id_field_is_a_failed_result():
    """A start response without the configured id field fails at once (no retry),
    naming the field and the keys present -- not a bare ``KeyError``."""
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(202, json={"status": "pending"})

    manifest = OperatorManifest.model_validate(
        {**ASYNC_MANIFEST_JSON, "execution": {**ASYNC_MANIFEST_JSON["execution"], "id_field": "task_id"}}
    )
    instance = ServiceInstance(service_id="x", service_name="long-running-op",
                               address="10.0.0.4", port=8080)
    async with _client(handler) as http:
        handle = await HttpAsyncPollingExecutionStrategy().start(http, instance, manifest, {})
    assert handle.done is True and handle.success is False
    assert "task_id" in handle.error
    assert "status" in handle.error


@pytest.mark.asyncio
async def test_http_async_poll_treats_failure_status_as_terminal_failure():
    """Celery's ``failure`` spelling terminates the job as failed with its error."""
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/jobs":
            return httpx.Response(200, json={"id": "job-1"})
        return httpx.Response(200, json={"status": "failure", "error": "boom"})

    manifest = OperatorManifest.model_validate(ASYNC_MANIFEST_JSON)
    instance = ServiceInstance(service_id="x", service_name="long-running-op",
                               address="10.0.0.4", port=8080)
    strategy = HttpAsyncPollingExecutionStrategy()
    async with _client(handler) as http:
        handle = await strategy.start(http, instance, manifest, {})
        handle = await strategy.poll(http, handle)
    assert handle.done is True
    assert handle.success is False
    assert handle.error == "boom"


@pytest.mark.asyncio
async def test_http_async_poll_status_is_case_insensitive():
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/jobs":
            return httpx.Response(200, json={"id": "job-1"})
        return httpx.Response(200, json={"status": "SUCCESS", "result": {"rows": 1}})

    manifest = OperatorManifest.model_validate(ASYNC_MANIFEST_JSON)
    instance = ServiceInstance(service_id="x", service_name="long-running-op",
                               address="10.0.0.4", port=8080)
    strategy = HttpAsyncPollingExecutionStrategy()
    async with _client(handler) as http:
        handle = await strategy.poll(http, await strategy.start(http, instance, manifest, {}))
    assert handle.success is True
    assert handle.output == {"rows": 1}


@pytest.mark.asyncio
async def test_http_async_poll_keeps_the_last_unknown_status():
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/jobs":
            return httpx.Response(200, json={"id": "job-1"})
        return httpx.Response(200, json={"status": "finished"})

    manifest = OperatorManifest.model_validate(ASYNC_MANIFEST_JSON)
    instance = ServiceInstance(service_id="x", service_name="long-running-op",
                               address="10.0.0.4", port=8080)
    strategy = HttpAsyncPollingExecutionStrategy()
    async with _client(handler) as http:
        handle = await strategy.poll(http, await strategy.start(http, instance, manifest, {}))
    assert handle.done is False
    assert handle.last_status == "finished"
    assert handle.max_duration_seconds == 3600.0


@pytest.mark.asyncio
@pytest.mark.parametrize("code", [500, 503, 408, 429])
async def test_http_sync_retryable_status_raises(code):
    """Raised so Dapr retries the activity: waiting may heal these."""
    manifest = OperatorManifest.model_validate(SYNC_MANIFEST_JSON)
    instance = ServiceInstance(service_id="x", service_name="text-to-sql",
                               address="10.0.0.4", port=8080)
    async with _client(lambda request: httpx.Response(code, text="busy")) as http:
        with pytest.raises(OperatorExecutionError):
            await HttpSyncExecutionStrategy().start(http, instance, manifest, {})


@pytest.mark.asyncio
async def test_http_sync_4xx_is_a_failed_result_not_retried():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(422, text="field 'nl' required")

    manifest = OperatorManifest.model_validate(SYNC_MANIFEST_JSON)
    instance = ServiceInstance(service_id="x", service_name="text-to-sql",
                               address="10.0.0.4", port=8080)
    async with _client(handler) as http:
        handle = await HttpSyncExecutionStrategy().start(http, instance, manifest, {})
    assert handle.done is True and handle.success is False
    assert handle.error == "HTTP 422: field 'nl' required"


@pytest.mark.asyncio
@pytest.mark.parametrize("response, expected", [
    (httpx.Response(200, json=["SELECT 1"]), "must be a JSON object, got list"),
    (httpx.Response(200, text="SELECT 1"), "not JSON"),
])
async def test_http_sync_non_object_output_is_a_clear_failure(response, expected):
    manifest = OperatorManifest.model_validate(SYNC_MANIFEST_JSON)
    instance = ServiceInstance(service_id="x", service_name="text-to-sql",
                               address="10.0.0.4", port=8080)
    async with _client(lambda request: response) as http:
        handle = await HttpSyncExecutionStrategy().start(http, instance, manifest, {})
    assert handle.done is True and handle.success is False
    assert expected in handle.error


def test_strategy_for_every_manifest_mode():
    assert isinstance(strategy_for("sync", "http"), HttpSyncExecutionStrategy)
    assert isinstance(strategy_for("async", "http"), HttpAsyncPollingExecutionStrategy)
