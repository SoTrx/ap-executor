"""Tests for dataset binding: filling an operator's input with the connection of
the dataset the AP runs against (services/datasets), and for accepting
ap-management's ``/plan`` state shape.
"""
import json
from pathlib import Path
from typing import Optional

import httpx
import pytest

from ap_executor.domain.ap_instance import ApInstance
from ap_executor.services.datasets import (
    DatabaseConnection,
    DatasetError,
    MomaDatasetCatalog,
    bind_datasets,
)
from ap_executor.services.executor.errors import OperatorExecutionError
from ap_executor.services.executor.execution import OperatorInvocationInput
from ap_executor.services.operator_resolver.manifest import OperatorManifest
from ap_executor.services.operator_resolver.registry import ServiceInstance
from ap_executor.workflows.operator_execution import execute_operator_activity

FIXTURES = Path(__file__).parent.parent / "fixtures"
TEXT_TO_SQL_ID = "1de6e343-6952-4361-a17f-e4a9f1eaeae2"

# in-dataset-discovery's manifest, as deployed, plus the binding.
TEXT_TO_SQL_MANIFEST = OperatorManifest.model_validate({
    "manifest_version": "0.1.0",
    "operator": "In-Dataset Discovery",
    "version": "1.8.5",
    "execution": {"mode": "sync", "protocol": "http", "endpoint": "/text2sql"},
    "inputs": [
        {"name": "question", "type": "string"},
        {"name": "parameters", "type": "object",
         "dataset": {"format": "db_info", "key": "db_info"}},
    ],
})

MATHE = DatabaseConnection(
    dataset_id="mathe-id", engine="PostgreSQL", host="postgres", port=5432,
    database="mathe", schema_name="mathe", username="reader", password="pw",
)

MATHE_DB_INFO = {
    "db_host": "postgres", "db_port": 5432, "db_database": "mathe",
    "db_schema": "mathe", "db_username": "reader", "db_pass": "pw",
}


class _FakeCatalog:
    def __init__(self, **connections: Optional[DatabaseConnection]) -> None:
        self._connections = connections

    async def connection(self, dataset_id: str) -> Optional[DatabaseConnection]:
        return self._connections[dataset_id]


# --- ApInstance ---------------------------------------------------------------

def _ap() -> dict:
    return json.loads((FIXTURES / "composed/01_02.json").read_text())


def test_plan_state_shape_is_unwrapped():
    """/plan's {op: {"inputs": {...}}} reads the same as {op: {...}}."""
    instance = ApInstance.model_validate({
        "ap": _ap(),
        "state": {TEXT_TO_SQL_ID: {"inputs": {"nl": "how many students?"}}},
    })
    assert instance.state == {TEXT_TO_SQL_ID: {"nl": "how many students?"}}


def test_flat_state_is_unchanged():
    state = {TEXT_TO_SQL_ID: {"nl": "q", "inputs": "an input called inputs"}}
    instance = ApInstance.model_validate({"ap": _ap(), "state": state})
    assert instance.state == state


def test_datasets_default_to_none_and_survive_the_dapr_round_trip():
    assert ApInstance.model_validate({"ap": _ap()}).datasets == []
    instance = ApInstance.model_validate({"ap": _ap(), "datasets": ["mathe-id"]})
    assert ApInstance.model_validate(instance.model_dump()).datasets == ["mathe-id"]


# --- bind_datasets ------------------------------------------------------------

@pytest.mark.asyncio
async def test_binding_writes_under_the_key_and_keeps_the_rest_of_the_input():
    inputs = {"question": "q", "parameters": {"table": "a guess", "db_info": {"db_host": "wrong"}}}
    bound = await bind_datasets(
        inputs, TEXT_TO_SQL_MANIFEST, ["mathe-id"], _FakeCatalog(**{"mathe-id": MATHE}))

    assert bound["parameters"] == {"table": "a guess", "db_info": MATHE_DB_INFO}
    assert bound["question"] == "q"
    assert inputs["parameters"]["db_info"] == {"db_host": "wrong"}  # caller's dict untouched


@pytest.mark.asyncio
async def test_binding_without_key_replaces_the_whole_input():
    manifest = TEXT_TO_SQL_MANIFEST.model_copy(deep=True)
    manifest.inputs[1].dataset.key = None
    bound = await bind_datasets({}, manifest, ["mathe-id"], _FakeCatalog(**{"mathe-id": MATHE}))
    assert bound["parameters"] == MATHE_DB_INFO


@pytest.mark.asyncio
async def test_datasets_without_a_database_are_skipped():
    catalog = _FakeCatalog(**{"files": None, "mathe-id": MATHE})
    bound = await bind_datasets({}, TEXT_TO_SQL_MANIFEST, ["files", "mathe-id"], catalog)
    assert bound["parameters"]["db_info"]["db_database"] == "mathe"


@pytest.mark.asyncio
@pytest.mark.parametrize("connections, message", [
    ({"files": None}, "none of the datasets"),
    ({"a": MATHE, "b": MATHE.model_copy(update={"dataset_id": "b"})}, "several datasets"),
])
async def test_binding_needs_exactly_one_database(connections, message):
    with pytest.raises(DatasetError, match=message):
        await bind_datasets({}, TEXT_TO_SQL_MANIFEST, list(connections), _FakeCatalog(**connections))


@pytest.mark.asyncio
async def test_unknown_format_is_named():
    manifest = TEXT_TO_SQL_MANIFEST.model_copy(deep=True)
    manifest.inputs[1].dataset.format = "jdbc_url"
    with pytest.raises(DatasetError, match="unknown dataset format 'jdbc_url'"):
        await bind_datasets({}, manifest, ["mathe-id"], _FakeCatalog(**{"mathe-id": MATHE}))


# --- MomaDatasetCatalog --------------------------------------------------------

MOMA_MATHE = {
    "nodes": [
        {"id": "ds", "labels": ["sc:Dataset"], "properties": {"name": "MathE"}},
        {"id": "conn", "labels": ["RelationalDatabase", "Data", "dg:DatabaseConnection"],
         "properties": {"engine": "PostgreSQL", "schema": "mathe",
                        "connectionString": "postgresql://postgres.shared:5432/mathe"}},
    ],
    "edges": [],
}


def _moma(handler) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


@pytest.mark.asyncio
async def test_moma_connection_reads_the_connection_node():
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json=MOMA_MATHE)

    async with _moma(handler) as http:
        conn = await MomaDatasetCatalog(http, "http://moma/", "reader", "pw").connection("mathe-id")

    assert str(seen[0].url) == "http://moma/api/v1/datasets/mathe-id"
    assert "authorization" not in seen[0].headers
    assert conn == MATHE.model_copy(update={"host": "postgres.shared"})


@pytest.mark.asyncio
async def test_moma_connection_defaults_the_schema_and_sends_the_executor_token():
    body = json.loads(json.dumps(MOMA_MATHE))
    del body["nodes"][1]["properties"]["schema"]
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json=body)

    class _Token:
        async def token(self) -> str:
            return "tok"

    async with _moma(handler) as http:
        conn = await MomaDatasetCatalog(http, "http://moma", "u", "p", _Token()).connection("x")

    assert conn.schema_name == "public"
    assert seen[0].headers["authorization"] == "Bearer tok"


@pytest.mark.asyncio
async def test_moma_dataset_without_a_connection_node_has_no_database():
    async with _moma(lambda r: httpx.Response(200, json={"nodes": MOMA_MATHE["nodes"][:1]})) as http:
        assert await MomaDatasetCatalog(http, "http://moma", "u", "p").connection("x") is None


@pytest.mark.asyncio
async def test_moma_error_is_a_dataset_error():
    async with _moma(lambda r: httpx.Response(404)) as http:
        with pytest.raises(DatasetError, match="HTTP 404 for dataset x"):
            await MomaDatasetCatalog(http, "http://moma", "u", "p").connection("x")


def test_from_env_names_what_is_missing():
    with pytest.raises(DatasetError, match="DATASET_DB_USERNAME, DATASET_DB_PASSWORD"):
        MomaDatasetCatalog.from_env(httpx.AsyncClient(), env={"MOMA_MANAGEMENT_URL": "http://moma"})


# --- the activity ---------------------------------------------------------------

class _FakeResolved:
    manifest = TEXT_TO_SQL_MANIFEST
    instance = ServiceInstance(service_id="x", service_name="text-to-sql",
                               address="10.0.0.9", port=8080)


class _FakeResolver:
    async def resolve(self, name, version):
        return _FakeResolved()


async def _run_activity(datasets, catalog):
    """Run the operator activity against a sync operator that echoes its body."""
    bodies: list[dict] = []

    def operator(request: httpx.Request) -> httpx.Response:
        bodies.append(json.loads(request.content))
        return httpx.Response(200, json={"sql_query": "SELECT 1"})

    inp = OperatorInvocationInput(
        operator_id="op", operator_name="Text to SQL", operator_labels=["Operator"],
        inputs={"question": "q", "parameters": {"db_info": {"from": "caller"}}},
        datasets=datasets,
    )
    await execute_operator_activity.__wrapped__(
        None, inp,
        http_client_factory=lambda: _moma(operator),
        operator_resolver_factory=lambda http: _FakeResolver(),
        token_provider_factory=lambda: None,
        dataset_catalog_factory=lambda http, token: catalog,
    )
    return bodies[0]


@pytest.mark.asyncio
async def test_activity_sends_the_bound_connection_to_the_operator():
    body = await _run_activity(["mathe-id"], _FakeCatalog(**{"mathe-id": MATHE}))
    assert body == {"question": "q", "parameters": {"db_info": MATHE_DB_INFO}}


@pytest.mark.asyncio
async def test_activity_without_datasets_sends_the_caller_values():
    body = await _run_activity([], catalog=None)
    assert body["parameters"] == {"db_info": {"from": "caller"}}


@pytest.mark.asyncio
async def test_activity_reports_binding_failures_as_the_operator_error():
    with pytest.raises(OperatorExecutionError, match="In-Dataset Discovery.*none of the datasets"):
        await _run_activity(["files"], _FakeCatalog(files=None))
