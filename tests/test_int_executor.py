"""Integration test for the AP-instance execution workflow.

Drives the real ``ap_execution_workflow`` orchestration generator against
dummy operators (real FastAPI apps) discovered through a dummy in-memory
Consul, all wired over a host-dispatching ASGI transport (no sockets). This
exercises the full slice end-to-end: execution ordering, per-operator input
resolution from the AP instance's ``state`` + upstream outputs,
Consul discovery, manifest fetch, strategy invocation, and result threading
between operators.

The orchestrator (``ap_execution.ap_execution_workflow``) calls the
production ``execute_operator_activity`` / ``poll_operator_activity``
directly by module-level name; those are Dapr-activity-decorated and can't be
invoked outside a running Dapr sidecar. So the two names are monkeypatched
(inside the ``ap_execution`` module, where the orchestrator looks them up) to
thin single-arg wrappers around the *real* activity bodies (reached via
``.__wrapped__``, same idiom as below for the workflow itself), with their
``http_client_factory``/``operator_resolver_factory`` DI seams pointed at the
dummy cluster transport — no activity-body duplication needed.
"""
import inspect
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict

import httpx
import pytest
from fastapi import FastAPI

import ap_executor.workflows.ap_execution as ap_execution_module
from ap_executor.domain.ap_instance import ApInstance
from ap_executor.services.executor.execution import ExecutionStatus, OperatorStatus
from ap_executor.services.operator_resolver import OperatorResolver
from ap_executor.workflows.ap_execution import (
    ap_execution_workflow as _decorated_workflow,
)
from ap_executor.workflows.operator_execution import (
    execute_operator_activity,
    poll_operator_activity,
)

# ``@wfr.workflow`` wraps the orchestrator into a Dapr-internal callable that
# can't be invoked directly outside a running Dapr sidecar (its own __call__
# takes no arguments — Dapr injects ctx/input through its own machinery).
# ``functools.wraps`` keeps the original generator function reachable via
# ``__wrapped__``, which is what actually needs driving here.
ap_execution_workflow = _decorated_workflow.__wrapped__

FIXTURES = Path(__file__).parent.parent / "fixtures"
CONSUL_ADDR = "http://consul:8500"

TEXT_TO_SQL_ID = "1de6e343-6952-4361-a17f-e4a9f1eaeae2"
SQL_PROVENANCE_ID = "68281dc0-9bb6-4caa-8bf8-b7d0054f1729"

TEXT_TO_SQL_MANIFEST = {
    "manifest_version": "0.1.0", "operator": "Text to SQL", "version": "1.0.0",
    "execution": {"mode": "sync", "protocol": "http", "endpoint": "/execute"},
    "inputs": [{"name": "nl", "type": "string", "required": True, "default": ""}],
    "outputs": [{"name": "query", "type": "string", "required": True, "default": ""}],
}

SQL_PROVENANCE_MANIFEST = {
    "manifest_version": "0.1.0", "operator": "SQL Provenance", "version": "1.0.0",
    "execution": {"mode": "sync", "protocol": "http", "endpoint": "/execute"},
    "inputs": [{"name": "sql", "type": "string", "required": True, "default": ""}],
    "outputs": [{"name": "provenance", "type": "string", "required": True, "default": ""}],
}


# --- dummy cluster (Consul + host-dispatched operator apps) -------------------

class _ClusterTransport(httpx.AsyncBaseTransport):
    """Dispatches each request to the dummy app registered under its URL host."""

    def __init__(self, apps: Dict[str, FastAPI]):
        self._transports = {host: httpx.ASGITransport(
            app=app) for host, app in apps.items()}

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        return await self._transports[request.url.host].handle_async_request(request)


def _make_consul_app(registry: Dict[str, str]) -> FastAPI:
    """Dummy Consul health API: maps a service slug to a healthy instance host."""
    app = FastAPI()

    @app.get("/v1/health/service/{service_name}")
    async def health(service_name: str) -> list:
        host = registry.get(service_name)
        if host is None:
            return []
        return [{
            "Service": {"ID": f"{service_name}-1", "Service": service_name,
                        "Address": host, "Port": 8080, "Meta": {"version": "1.0.0"}},
            "Node": {"Address": host},
        }]

    return app


# --- test doubles for the two Dapr activities, backed by the dummy cluster ----

def _make_activities(transport: httpx.AsyncBaseTransport):
    """Thin single-arg wrappers around the real activity bodies (via
    ``.__wrapped__``), with their DI seams pointed at the dummy cluster
    transport — matching how ``_FakeWorkflowContext.call_activity`` below
    invokes them (single positional arg, no Dapr ``WorkflowActivityContext``).
    """
    real_execute = execute_operator_activity.__wrapped__
    real_poll = poll_operator_activity.__wrapped__

    async def execute(inp) -> dict:
        return await real_execute(
            None, inp,
            http_client_factory=lambda: httpx.AsyncClient(transport=transport),
            operator_resolver_factory=lambda http: OperatorResolver(http, CONSUL_ADDR),
        )

    async def poll(handle) -> dict:
        return await real_poll(
            None, handle,
            http_client_factory=lambda: httpx.AsyncClient(transport=transport),
        )

    return execute, poll


# --- a fake orchestration context that actually runs the activities -----------

class _FakeWorkflowContext:
    """Minimal DaprWorkflowContext stand-in that resolves activities/timers inline."""
    instance_id = "int-executor-test"

    def __init__(self):
        # Every snapshot the orchestrator published, in order — the real Dapr
        # context keeps only the latest, but the sequence is the whole point of
        # progress reporting, so the fake records all of them.
        self.custom_statuses: list = []
        # Replay-safe clock; each timer moves it forward by its interval.
        # UTC without a time zone, as Dapr gives it.
        self.current_utc_datetime = datetime(2026, 1, 1)

    def call_activity(self, activity, *, input, retry_policy=None):
        return activity(input)

    def create_timer(self, interval):
        self.current_utc_datetime += interval

        async def _noop():
            return None
        return _noop()

    def set_custom_status(self, custom_status):
        self.custom_statuses.append(json.loads(custom_status))


async def _drive(generator):
    """Run an orchestration generator to completion, awaiting whatever it yields.

    A failing activity is thrown back *into* the generator rather than allowed to
    propagate out of the driver: that is what the real Dapr runtime does, and it
    is the only way the orchestrator's own ``except`` block -- which turns the
    failure into an error ``OperatorResult`` instead of losing the whole run --
    is reachable from these tests at all.
    """
    to_send = None
    to_throw = None
    try:
        while True:
            if to_throw is not None:
                yielded, to_throw = generator.throw(to_throw), None
            else:
                yielded = generator.send(to_send)
            to_send = None
            if inspect.isawaitable(yielded):
                try:
                    to_send = await yielded
                except Exception as exc:  # noqa: BLE001 - mirrors Dapr's activity-failure surface
                    to_throw = exc
            else:
                to_send = yielded
    except StopIteration as stop:
        return stop.value


def _load_instance(name: str, parameters: dict) -> ApInstance:
    ap_json = json.loads((FIXTURES / name).read_text())
    return ApInstance.model_validate({"ap": ap_json, "state": parameters})


@pytest.fixture(autouse=True)
def recorded(monkeypatch):
    """The MoMa recording activity, replaced by the list of results it is given."""
    calls = []

    async def record(result):
        calls.append(result)
    monkeypatch.setattr(ap_execution_module, "record_evaluation_activity", record)
    return calls


@pytest.fixture
def patch_activities(monkeypatch):
    """Monkeypatch the orchestrator's activity lookups to the dummy-cluster doubles."""
    def _apply(transport: httpx.AsyncBaseTransport):
        execute_activity, poll_activity = _make_activities(transport)
        monkeypatch.setattr(ap_execution_module,
                            "execute_operator_activity", execute_activity)
        monkeypatch.setattr(ap_execution_module,
                            "poll_operator_activity", poll_activity)

    return _apply


@pytest.mark.asyncio
async def test_ap_instance_two_operator_chain(operator_apps, patch_activities):
    """An AP instance's parameter flows into op1, whose output feeds op2 via the graph mapping."""
    text_to_sql = operator_apps.sync(
        TEXT_TO_SQL_MANIFEST, lambda inp: {"query": f"SELECT -- {inp['nl']}"}
    )
    sql_provenance = operator_apps.sync(
        SQL_PROVENANCE_MANIFEST, lambda inp: {
            "provenance": f"lineage({inp['sql']})"}
    )
    cluster = _ClusterTransport({
        "consul": _make_consul_app({"text-to-sql": "text-to-sql", "sql-provenance": "sql-provenance"}),
        "text-to-sql": text_to_sql,
        "sql-provenance": sql_provenance,
    })
    patch_activities(cluster)

    instance = _load_instance("composed/01_02.json",
                              {TEXT_TO_SQL_ID: {"nl": "show me all users"}})
    ctx = _FakeWorkflowContext()
    result = await _drive(ap_execution_workflow(ctx, instance))

    assert result.status == ExecutionStatus.SUCCESS
    by_id = {op.operator_id: op for op in result.operators}
    assert by_id[TEXT_TO_SQL_ID].status == OperatorStatus.SUCCESS
    assert by_id[TEXT_TO_SQL_ID].result == {
        "query": "SELECT -- show me all users"}
    # op2's `sql` input was wired from op1's `query` output (query -> sql rename).
    assert by_id[SQL_PROVENANCE_ID].result == {
        "provenance": "lineage(SELECT -- show me all users)"}


@pytest.mark.asyncio
async def test_operator_reporting_error_in_a_200_stops_the_chain(operator_apps, patch_activities):
    """A failed operator ends the run: the next one would only work on an error body."""
    calls = []
    text_to_sql = operator_apps.sync(
        TEXT_TO_SQL_MANIFEST, lambda inp: {"status": "error", "message": "no such table"})
    sql_provenance = operator_apps.sync(
        SQL_PROVENANCE_MANIFEST, lambda inp: calls.append(inp) or {"provenance": "x"})
    cluster = _ClusterTransport({
        "consul": _make_consul_app({"text-to-sql": "text-to-sql", "sql-provenance": "sql-provenance"}),
        "text-to-sql": text_to_sql,
        "sql-provenance": sql_provenance,
    })
    patch_activities(cluster)

    instance = _load_instance("composed/01_02.json",
                              {TEXT_TO_SQL_ID: {"nl": "show me all users"}})
    result = await _drive(ap_execution_workflow(_FakeWorkflowContext(), instance))

    assert result.status == ExecutionStatus.ERROR
    assert [(op.operator_id, op.status, op.error) for op in result.operators] == [
        (TEXT_TO_SQL_ID, OperatorStatus.ERROR, "no such table")]
    assert calls == []


@pytest.mark.asyncio
async def test_ap_instance_async_operator_polls_through_orchestrator(operator_apps, patch_activities, recorded):
    """A single async operator is started and polled to completion by the orchestrator."""
    ap_id = "b1000000-0000-4000-8000-000000000001"
    op_id = "b1000000-0000-4000-8000-000000000002"
    manifest = {
        "manifest_version": "0.1.0", "operator": "Async Job", "version": "1.0.0",
        "execution": {"mode": "async", "protocol": "http",
                      "start_endpoint": "/jobs", "poll_endpoint": "/jobs/{id}"},
        "inputs": [{"name": "payload", "type": "string", "required": True, "default": ""}],
        "outputs": [{"name": "rows", "type": "number", "required": True, "default": 0}],
    }
    async_op = operator_apps.async_(manifest, {"rows": 42}, running_polls=1)
    cluster = _ClusterTransport({
        "consul": _make_consul_app({"async-job": "async-job"}),
        "async-job": async_op,
    })
    patch_activities(cluster)

    ap_json = {
        "nodes": [
            {"id": ap_id, "labels": ["Analytical_Pattern"],
             "properties": {"name": "Async AP", "process": "job", "publishedDate": "2026-01-01"}},
            {"id": op_id, "labels": ["Async_Operator", "Operator"],
             "properties": {"name": "Async Job", "version": "1.0.0", "step": 1,
                            "inputs": [{"name": "payload", "type": "string", "required": True, "default": ""}],
                            "outputs": [{"name": "rows", "type": "number", "required": True, "default": 0}]}},
        ],
        "edges": [{"from": ap_id, "to": op_id, "labels": ["consist_of"]}],
    }
    instance = ApInstance.model_validate(
        {"ap": ap_json, "state": {op_id: {"payload": "go"}}})
    result = await _drive(ap_execution_workflow(_FakeWorkflowContext(), instance))

    assert result.status == ExecutionStatus.SUCCESS
    assert result.operators[0].status == OperatorStatus.SUCCESS
    assert result.operators[0].result == {"rows": 42}
    assert result.operators[0].execution_mode == "async"

    # Timed on the workflow clock, which only the poll timers move here.
    assert result.started_at == datetime(2026, 1, 1, tzinfo=timezone.utc)
    assert result.operators[0].duration_seconds > 0
    assert result.operators[0].duration_seconds % 5 == 0
    assert result.duration_seconds == result.operators[0].duration_seconds
    # ...and the finished run is handed to MoMa, under the AP it ran.
    assert recorded == [result]
    assert result.ap_id == ap_id


@pytest.mark.asyncio
async def test_async_operator_that_never_finishes_stops_at_max_duration(operator_apps, patch_activities):
    """A job stuck in a status the executor does not know ends at the manifest's
    max_duration_seconds, and the error names that last status."""
    ap_id = "b2000000-0000-4000-8000-000000000001"
    op_id = "b2000000-0000-4000-8000-000000000002"
    manifest = {
        "manifest_version": "0.1.0", "operator": "Async Job", "version": "1.0.0",
        "execution": {"mode": "async", "protocol": "http", "max_duration_seconds": 12,
                      "start_endpoint": "/jobs", "poll_endpoint": "/jobs/{id}"},
    }
    patch_activities(_ClusterTransport({
        "consul": _make_consul_app({"async-job": "async-job"}),
        "async-job": operator_apps.async_(manifest, {}, running_polls=10**6),
    }))
    instance = ApInstance.model_validate({"ap": {
        "nodes": [
            {"id": ap_id, "labels": ["Analytical_Pattern"],
             "properties": {"name": "Async AP", "process": "job", "publishedDate": "2026-01-01"}},
            {"id": op_id, "labels": ["Async_Operator", "Operator"],
             "properties": {"name": "Async Job", "step": 1}},
        ],
        "edges": [{"from": ap_id, "to": op_id, "labels": ["consist_of"]}],
    }})
    result = await _drive(ap_execution_workflow(_FakeWorkflowContext(), instance))

    assert result.operators[0].status == OperatorStatus.ERROR
    assert result.operators[0].error.startswith("no terminal status after 15s (last status: 'running')")


@pytest.mark.asyncio
async def test_progress_is_published_before_each_operator_runs(operator_apps, patch_activities):
    """The orchestrator publishes an ExecutionResult-shaped custom status as it goes.

    Polling ``/execute/async/{task_id}`` only ever exposed a scalar ``"running"``
    until the workflow completed, which for a real AP is a minute of a UI having
    nothing to show. Each snapshot has to name *every* operator — so a caller can
    render "step N of M" — with the in-flight one marked ``running``, the ones
    behind it carrying their real results, and the ones ahead still ``pending``.
    """
    text_to_sql = operator_apps.sync(
        TEXT_TO_SQL_MANIFEST, lambda inp: {"query": f"SELECT -- {inp['nl']}"}
    )
    sql_provenance = operator_apps.sync(
        SQL_PROVENANCE_MANIFEST, lambda inp: {
            "provenance": f"lineage({inp['sql']})"}
    )
    cluster = _ClusterTransport({
        "consul": _make_consul_app({"text-to-sql": "text-to-sql", "sql-provenance": "sql-provenance"}),
        "text-to-sql": text_to_sql,
        "sql-provenance": sql_provenance,
    })
    patch_activities(cluster)

    instance = _load_instance("composed/01_02.json",
                              {TEXT_TO_SQL_ID: {"nl": "show me all users"}})
    ctx = _FakeWorkflowContext()
    await _drive(ap_execution_workflow(ctx, instance))

    # One snapshot per operator, each published *before* that operator is dispatched.
    assert len(ctx.custom_statuses) == 2

    first, second = ctx.custom_statuses
    assert first["status"] == "running"
    assert first["workflow_instance_id"] == ctx.instance_id
    assert [(o["operator_id"], o["status"]) for o in first["operators"]] == [
        (TEXT_TO_SQL_ID, "running"),
        (SQL_PROVENANCE_ID, "pending"),
    ]
    # Nothing has produced a value yet, and the names are already there to render.
    assert [o["operator_name"] for o in first["operators"]] == [
        "Text to SQL", "SQL Provenance"]
    assert all(o["result"] is None for o in first["operators"])

    assert [(o["operator_id"], o["status"]) for o in second["operators"]] == [
        (TEXT_TO_SQL_ID, "success"),
        (SQL_PROVENANCE_ID, "running"),
    ]
    # The finished operator carries its real output, so a live view can fill in
    # the value the next operator is about to consume.
    assert second["operators"][0]["result"] == {
        "query": "SELECT -- show me all users"}


@pytest.mark.asyncio
async def test_oversized_progress_drops_values_but_keeps_statuses(
        operator_apps, patch_activities, monkeypatch):
    """Past the size cap the snapshot sheds results rather than the progress itself.

    Dapr rewrites the whole custom status on every update, so a multi-megabyte
    operator result must not be recopied once per step. Statuses are what live
    progress needs; the values still come back in the final ExecutionResult.
    """
    monkeypatch.setattr(ap_execution_module, "MAX_CUSTOM_STATUS_BYTES", 256)

    big = "x" * 5000
    text_to_sql = operator_apps.sync(
        TEXT_TO_SQL_MANIFEST, lambda inp: {"query": big})
    sql_provenance = operator_apps.sync(
        SQL_PROVENANCE_MANIFEST, lambda inp: {"provenance": "ok"})
    cluster = _ClusterTransport({
        "consul": _make_consul_app({"text-to-sql": "text-to-sql", "sql-provenance": "sql-provenance"}),
        "text-to-sql": text_to_sql,
        "sql-provenance": sql_provenance,
    })
    patch_activities(cluster)

    instance = _load_instance("composed/01_02.json",
                              {TEXT_TO_SQL_ID: {"nl": "anything"}})
    ctx = _FakeWorkflowContext()
    result = await _drive(ap_execution_workflow(ctx, instance))

    second = ctx.custom_statuses[1]
    assert [(o["operator_id"], o["status"]) for o in second["operators"]] == [
        (TEXT_TO_SQL_ID, "success"),
        (SQL_PROVENANCE_ID, "running"),
    ]
    assert second["operators"][0]["result"] is None
    # ...and the value is untouched where it actually matters.
    by_id = {op.operator_id: op for op in result.operators}
    assert by_id[TEXT_TO_SQL_ID].result == {"query": big}



# --- except-block operator identity (regression: activity_input unbound/stale) -

def _load_ap(name: str) -> dict:
    return json.loads((FIXTURES / name).read_text())


@pytest.mark.asyncio
async def test_first_operator_input_resolution_failure_is_reported_gracefully(monkeypatch):
    """``resolve_operator_input_values`` runs *before* ``activity_input`` is
    built. If it raises for the very first operator, the except block used to
    reach for an ``activity_input`` that this iteration never assigned,
    raising ``UnboundLocalError`` instead of returning an ERROR result."""
    ap = _load_ap("composed/01_02.json")
    instance = ApInstance.model_validate({"ap": ap, "state": {}})

    def _boom(self, operator_id):
        raise ValueError("malformed mapping")

    monkeypatch.setattr(ApInstance, "resolve_operator_input_values", _boom)

    result = await _drive(ap_execution_workflow(_FakeWorkflowContext(), instance))

    assert result.status == ExecutionStatus.ERROR
    assert len(result.operators) == 1
    failed = result.operators[0]
    assert failed.operator_id == TEXT_TO_SQL_ID
    assert failed.status == OperatorStatus.ERROR
    assert "malformed mapping" in failed.error


@pytest.mark.asyncio
async def test_second_operator_failure_reports_its_own_version_not_the_first_operators(
    operator_apps, patch_activities, monkeypatch,
):
    """The except block used to read ``activity_input.operator_version``,
    which by the time operator 2 fails still holds operator 1's
    ``OperatorInvocationInput`` -- reporting the wrong operator's version."""
    ap = _load_ap("composed/01_02.json")
    for node in ap["nodes"]:
        if node["id"] == SQL_PROVENANCE_ID:
            node["properties"]["version"] = "2.0.0"
    instance = ApInstance.model_validate(
        {"ap": ap, "state": {TEXT_TO_SQL_ID: {"nl": "show me all users"}}})

    text_to_sql_app = operator_apps.sync(
        TEXT_TO_SQL_MANIFEST, lambda body: {"query": f"SELECT * FROM x WHERE {body['nl']}"})
    transport = _ClusterTransport({
        "consul": _make_consul_app({"text-to-sql": "op1", "sql-provenance": "op2"}),
        "op1": text_to_sql_app,
    })
    patch_activities(transport)

    # SQL Provenance resolves fine but the second call into
    # resolve_operator_input_values (made once execute_operator_activity is
    # dispatched for it) raises -- op1 must complete normally first.
    real_resolve = ApInstance.resolve_operator_input_values
    calls = {"n": 0}

    def _fail_on_second(self, operator_id):
        calls["n"] += 1
        if calls["n"] == 2:
            raise ValueError("sql provenance exploded")
        return real_resolve(self, operator_id)

    monkeypatch.setattr(
        ApInstance, "resolve_operator_input_values", _fail_on_second)

    result = await _drive(ap_execution_workflow(_FakeWorkflowContext(), instance))

    by_id = {op.operator_id: op for op in result.operators}
    assert by_id[TEXT_TO_SQL_ID].status == OperatorStatus.SUCCESS
    assert by_id[SQL_PROVENANCE_ID].status == OperatorStatus.ERROR
    assert by_id[SQL_PROVENANCE_ID].operator_version == "2.0.0"


# --- the planner's magic-operator contract, against the real operator app -----

MAGIC_INSTRUCTION_AP = Path(__file__).parent.parent / \
    "e2e" / "magic_instruction_e2e.json"
MAGIC_ECHO_DECLARATION = Path(__file__).parent.parent / \
    "e2e" / "declarations" / "magic-echo-a.yaml"
MAGIC_OPERATOR_DECLARATION = Path(__file__).parent.parent / \
    "e2e" / "declarations" / "magic-operator.yaml"

ECHO_ID = "e0000000-0000-0000-0000-000000000002"
MAGIC_ID = "e0000000-0000-0000-0000-000000000004"
INSTRUCTION = "Rewrite the given summary as a single question."


def _magic_cluster():
    """The same two declarations e2e/docker-compose.yml mounts, served by the
    real ``magic_operator`` app -- so this runs the identical slice the Docker
    e2e suite does, minus Consul, Dapr and the network."""
    from magic_operator.app import create_app
    from magic_operator.config import load_config

    def _app(declaration: Path):
        return create_app(load_config({"MAGIC_OPERATOR_CONFIG_PATH": str(declaration)}))

    registry = {"magic-echo-a": "echo-host", "magic-operator": "magic-host"}
    return _ClusterTransport({
        "consul": _make_consul_app(registry),
        "echo-host": _app(MAGIC_ECHO_DECLARATION),
        "magic-host": _app(MAGIC_OPERATOR_DECLARATION),
    })


@pytest.mark.asyncio
async def test_planner_shaped_magic_operator_receives_instruction_and_wired_payload(
    patch_activities,
):
    """ap-management's contract, whole: the `instruction` arrives as an
    instantiation parameter and becomes the prompt, while the payload input --
    named `summary` after the upstream output it consumes, a name the deployed
    operator's manifest cannot contain -- survives ``_filter_inputs`` and is
    handed to the model under that same label."""
    from magic_operator.llm.mock import MOCK_PREFIX

    patch_activities(_magic_cluster())
    instance = ApInstance.model_validate({
        "ap": json.loads(MAGIC_INSTRUCTION_AP.read_text()),
        "state": {ECHO_ID: {"topic": "solar power"},
                  MAGIC_ID: {"instruction": INSTRUCTION}},
    })

    result = await _drive(ap_execution_workflow(_FakeWorkflowContext(), instance))

    assert result.status == ExecutionStatus.SUCCESS
    by_id = {op.operator_id: op for op in result.operators}

    expected_summary = f"{MOCK_PREFIX}Summarize the topic: solar power"
    assert by_id[ECHO_ID].result == {"summary": expected_summary}
    assert by_id[MAGIC_ID].result == {
        "response": f"{MOCK_PREFIX}{INSTRUCTION}\n\nsummary:\n{expected_summary}"
    }


@pytest.mark.asyncio
async def test_magic_operator_is_never_handed_the_ap_graph(patch_activities):
    """``additional_inputs`` must not quietly turn the AP graph the executor
    offers every operator into prompt text."""
    patch_activities(_magic_cluster())
    instance = ApInstance.model_validate({
        "ap": json.loads(MAGIC_INSTRUCTION_AP.read_text()),
        "state": {ECHO_ID: {"topic": "solar power"},
                  MAGIC_ID: {"instruction": INSTRUCTION}},
    })

    result = await _drive(ap_execution_workflow(_FakeWorkflowContext(), instance))

    response = {op.operator_id: op for op in result.operators}[MAGIC_ID].result["response"]
    assert "Analytical_Pattern" not in response
    assert "consist_of" not in response


@pytest.mark.asyncio
async def test_magic_operator_without_an_instruction_errors(patch_activities):
    """The instruction is required in the served manifest, so the executor stops
    before the call -- no empty prompt reaches the model."""
    patch_activities(_magic_cluster())
    instance = ApInstance.model_validate({
        "ap": json.loads(MAGIC_INSTRUCTION_AP.read_text()),
        "state": {ECHO_ID: {"topic": "solar power"}},
    })

    result = await _drive(ap_execution_workflow(_FakeWorkflowContext(), instance))

    assert result.status in (ExecutionStatus.ERROR, ExecutionStatus.PARTIAL_SUCCESS)
    by_id = {op.operator_id: op for op in result.operators}
    assert by_id[MAGIC_ID].status == OperatorStatus.ERROR
