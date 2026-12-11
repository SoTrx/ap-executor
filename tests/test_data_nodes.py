"""Data nodes as operator inputs: an ``input`` edge without a mapping passes its
whole source node (a dataset, for instance) to the operator input typed with one
of the node's labels. Also covers accepting ap-management's ``/plan`` state shape.
"""
import json

import httpx
import pytest

from ap_executor.domain.ap_instance import ApInstance
from ap_executor.services.executor.execution import OperatorInvocationInput
from ap_executor.services.operator_resolver import OperatorManifest, ServiceInstance
from ap_executor.workflows.operator_execution import _bind_data_nodes, execute_operator_activity

AP_ID = "00000000-0000-0000-0000-000000000001"
OP_ID = "00000000-0000-0000-0000-000000000002"
DB_ID = "00000000-0000-0000-0000-000000000003"
TABLE_ID = "00000000-0000-0000-0000-000000000004"
UPSTREAM_ID = "00000000-0000-0000-0000-000000000005"
RESULT_ID = "00000000-0000-0000-0000-000000000006"

MATHE = {"id": DB_ID, "labels": ["RelationalDatabase", "Data"],
         "properties": {"name": "mathe", "schema": "mathe"}}

TEXT_TO_SQL = OperatorManifest.model_validate({
    "manifest_version": "0.1.0",
    "operator": "Text to SQL",
    "version": "0.1.0",
    "execution": {"mode": "sync", "protocol": "http", "endpoint": "/generate"},
    "inputs": [
        {"name": "question", "type": "string"},
        {"name": "db", "type": "RelationalDatabase"},
    ],
})


def _instance(state=None) -> ApInstance:
    """Text to SQL fed by the MathE database (unmapped) and an upstream output (mapped)."""
    return ApInstance.model_validate({
        "ap": {
            "nodes": [
                {"id": AP_ID, "labels": ["Analytical_Pattern"], "properties": {"name": "Ask MathE"}},
                {"id": OP_ID, "labels": ["Operator"], "properties": {
                    "name": "Text to SQL",
                    "inputs": [{"name": "question", "type": "string"},
                               {"name": "db", "type": "RelationalDatabase"}]}},
                {"id": UPSTREAM_ID, "labels": ["Operator"], "properties": {
                    "name": "Rephrase", "outputs": [{"name": "text", "type": "string"}]}},
                {"id": RESULT_ID, "labels": ["ResultType", "string"], "properties": {"name": "text"}},
                MATHE,
                {"id": TABLE_ID, "labels": ["Table", "Data"], "properties": {"name": "mathe.question"}},
            ],
            "edges": [
                {"from": AP_ID, "to": OP_ID, "labels": ["consist_of"]},
                {"from": AP_ID, "to": UPSTREAM_ID, "labels": ["consist_of"]},
                {"from": OP_ID, "to": UPSTREAM_ID, "labels": ["follows"]},
                {"from": TABLE_ID, "to": DB_ID, "labels": ["containedIn"]},
                {"from": DB_ID, "to": OP_ID, "labels": ["input"]},
                {"from": UPSTREAM_ID, "to": RESULT_ID, "labels": ["output"],
                 "properties": {"mapping": {"to['text']": "from['outputs']['text']"}}},
                {"from": RESULT_ID, "to": OP_ID, "labels": ["input"],
                 "properties": {"mapping": {"to['inputs']['question']": "from['text']"}}},
            ],
        },
        "state": state or {},
    })


# --- ApInstance ---------------------------------------------------------------

def test_data_nodes_are_the_sources_of_unmapped_input_edges():
    assert _instance().data_nodes(OP_ID) == [MATHE]
    assert _instance().data_nodes(UPSTREAM_ID) == []


def test_plan_state_shape_is_unwrapped():
    """/plan's {op: {"inputs": {...}}} reads the same as {op: {...}}."""
    instance = _instance({OP_ID: {"inputs": {"question": "how many students?"}}})
    assert instance.state == {OP_ID: {"question": "how many students?"}}


def test_flat_state_is_unchanged():
    state = {OP_ID: {"question": "q", "inputs": "an input called inputs"}}
    assert _instance(state).state == state


# --- _bind_data_nodes -----------------------------------------------------------

def test_node_fills_the_input_of_its_type_and_wins_over_the_caller():
    bound = _bind_data_nodes({"question": "q", "db": "a guess"}, TEXT_TO_SQL, [MATHE])
    assert bound == {"question": "q", "db": MATHE}


@pytest.mark.parametrize("labels", [["RelationalDatabase", "Data"], ["CsvSet", "Data"]])
def test_a_parent_type_takes_any_of_its_subtypes(labels):
    node = {**MATHE, "labels": labels}
    any_tables = TEXT_TO_SQL.model_copy(update={"inputs": [
        TEXT_TO_SQL.inputs[0], TEXT_TO_SQL.inputs[1].model_copy(update={"type": "StructuredData"})]})
    assert _bind_data_nodes({}, any_tables, [node]) == {"db": node}


def test_a_parent_type_does_not_take_another_branch():
    pdfs = {**MATHE, "labels": ["PDFSet", "Data"]}
    any_tables = TEXT_TO_SQL.model_copy(update={"inputs": [
        TEXT_TO_SQL.inputs[1].model_copy(update={"type": "StructuredData"})]})
    assert _bind_data_nodes({}, any_tables, [pdfs]) == {}


def test_node_no_input_is_typed_for_is_not_sent():
    explain = TEXT_TO_SQL.model_copy(update={"inputs": TEXT_TO_SQL.inputs[:1]})
    assert _bind_data_nodes({"question": "q"}, explain, [MATHE]) == {"question": "q"}


def test_two_nodes_for_one_input_is_an_error():
    other = {**MATHE, "id": "other"}
    with pytest.raises(ValueError, match=f"input 'db' .* several nodes: {DB_ID}, other"):
        _bind_data_nodes({}, TEXT_TO_SQL, [MATHE, other])


# --- the activity ---------------------------------------------------------------

class _FakeResolved:
    manifest = TEXT_TO_SQL
    instance = ServiceInstance(service_id="x", service_name="text-to-sql",
                               address="10.0.0.9", port=8080)


class _FakeResolver:
    async def resolve(self, name, version):
        return _FakeResolved()


async def _run_activity(data_nodes):
    """Run the operator activity against a sync operator that records its body."""
    bodies: list[dict] = []

    def operator(request: httpx.Request) -> httpx.Response:
        bodies.append(json.loads(request.content))
        return httpx.Response(200, json={"sql_query": "SELECT 1"})

    inp = OperatorInvocationInput(
        operator_id=OP_ID, operator_name="Text to SQL", operator_labels=["Operator"],
        inputs={"question": "q"}, data_nodes=data_nodes,
    )
    handle = await execute_operator_activity.__wrapped__(
        None, inp,
        http_client_factory=lambda: httpx.AsyncClient(transport=httpx.MockTransport(operator)),
        operator_resolver_factory=lambda http: _FakeResolver(),
        token_provider_factory=lambda: None,
    )
    return handle, bodies


@pytest.mark.asyncio
async def test_activity_sends_the_data_node_to_the_operator():
    _, bodies = await _run_activity(_instance().data_nodes(OP_ID))
    assert bodies == [{"question": "q", "db": MATHE}]


@pytest.mark.asyncio
async def test_activity_without_a_data_node_reports_the_missing_input():
    handle, bodies = await _run_activity([])
    assert bodies == []
    assert "missing required input(s): db" in handle["error"]


@pytest.mark.asyncio
async def test_activity_fails_at_once_when_two_nodes_fit():
    handle, bodies = await _run_activity([MATHE, {**MATHE, "id": "other"}])
    assert bodies == []
    assert "several nodes" in handle["error"]
