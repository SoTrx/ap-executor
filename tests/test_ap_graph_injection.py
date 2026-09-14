"""Tests for offering the AP graph to operators as ``nodes``/``edges`` (change 1),
for nested-path mapping targets (change 2), and for the ``additional_inputs``
passthrough those two have to stay compatible with (change 3).
"""
import json
from pathlib import Path

import pytest

from ap_executor.domain.ap_instance import ApInstance
from ap_executor.services.executor.errors import OperatorExecutionError
from ap_executor.services.operator_resolver.manifest import OperatorManifest
from ap_executor.workflows.operator_execution import _filter_inputs

FIXTURES = Path(__file__).parent.parent / "fixtures"

TEXT_TO_SQL_ID = "1de6e343-6952-4361-a17f-e4a9f1eaeae2"
SQL_PROVENANCE_ID = "68281dc0-9bb6-4caa-8bf8-b7d0054f1729"


def _base_ap() -> dict:
    return json.loads((FIXTURES / "composed/01_02.json").read_text())


def _ap_declaring_nodes_edges() -> dict:
    """The 01_02 AP, with the downstream operator additionally declaring
    ``nodes``/``edges`` inputs and its input edge mapping the produced SQL into
    ``nodes[1].properties.query`` instead of a flat ``sql`` input."""
    ap = _base_ap()
    for node in ap["nodes"]:
        if node["id"] == SQL_PROVENANCE_ID:
            node["properties"]["inputs"] = [
                {"name": "sql", "type": "string", "required": True, "default": ""},
                {"name": "nodes", "type": "string", "required": False, "default": None},
                {"name": "edges", "type": "string", "required": False, "default": None},
            ]
    for edge in ap["edges"]:
        if edge.get("labels") == ["input"] and edge["to"] == SQL_PROVENANCE_ID:
            edge["properties"]["mapping"] = {
                "to['inputs']['nodes'][1]['properties']['query']": "from['query']"
            }
    return ap


def _manifest(inputs: list[dict], **extra) -> OperatorManifest:
    return OperatorManifest.model_validate({
        "manifest_version": "0.1.0",
        "operator": "SQL Provenance",
        "version": "1.0.0",
        "execution": {"mode": "sync", "protocol": "http", "endpoint": "/execute"},
        "inputs": inputs,
        **extra,
    })


# --- change 1: AP offered as nodes/edges -------------------------------------

def test_operator_not_declaring_nodes_edges_sees_unchanged_payload():
    """Regression guard: an operator whose manifest declares neither ``nodes``
    nor ``edges`` gets exactly what it got before (``_filter_inputs`` drops them).
    """
    instance = ApInstance.model_validate(
        {"ap": _base_ap(), "state": {TEXT_TO_SQL_ID: {"nl": "show me all users"}}}
    )
    resolved = instance.resolve_operator_input_values(TEXT_TO_SQL_ID)

    manifest = _manifest(
        [{"name": "nl", "type": "string", "required": True, "default": ""}])
    assert _filter_inputs(resolved, manifest) == {"nl": "show me all users"}


def test_operator_declaring_nodes_edges_receives_the_ap():
    """An operator declaring ``nodes``/``edges`` is handed the AP's own graph,
    with ``Edge.from_`` serialised under its ``"from"`` alias."""
    ap = _ap_declaring_nodes_edges()
    instance = ApInstance.model_validate({"ap": ap, "state": {}})

    resolved = instance.resolve_operator_input_values(SQL_PROVENANCE_ID)

    assert [n["id"] for n in resolved["nodes"]] == [n["id"] for n in ap["nodes"]]
    assert resolved["edges"][0]["from"] == ap["edges"][0]["from"]
    assert all("from_" not in e for e in resolved["edges"])

    manifest = _manifest([
        {"name": "sql", "type": "string", "required": False, "default": ""},
        {"name": "nodes", "type": "string", "required": False, "default": None},
        {"name": "edges", "type": "string", "required": False, "default": None},
    ])
    filtered = _filter_inputs(resolved, manifest)
    assert filtered["nodes"] == resolved["nodes"]
    assert filtered["edges"] == resolved["edges"]


def test_caller_state_overrides_injected_ap():
    """``state[op_id]["nodes"]`` wins over the injected AP (precedence:
    injected AP -> caller state -> upstream-wired values)."""
    instance = ApInstance.model_validate(
        {"ap": _base_ap(), "state": {TEXT_TO_SQL_ID: {"nodes": "SENTINEL"}}}
    )
    resolved = instance.resolve_operator_input_values(TEXT_TO_SQL_ID)
    assert resolved["nodes"] == "SENTINEL"


# --- change 2: nested-path mapping targets ---------------------------------

def test_flat_input_path_still_maps_to_top_level_input():
    """Regression guard: ``to['inputs']['sql']`` still writes the top-level
    ``sql`` input (single-segment path == the old ``_last_key`` behaviour)."""
    instance = ApInstance.model_validate(
        {"ap": _base_ap(), "state": {TEXT_TO_SQL_ID: {"query": "SELECT 1"}}}
    )
    resolved = instance.resolve_operator_input_values(SQL_PROVENANCE_ID)
    assert resolved["sql"] == "SELECT 1"


def test_nested_path_writes_into_injected_ap_copy():
    """``to['inputs']['nodes'][1]['properties']['query']`` writes the produced
    SQL into the injected graph the operator receives."""
    ap = _ap_declaring_nodes_edges()
    instance = ApInstance.model_validate(
        {"ap": ap, "state": {TEXT_TO_SQL_ID: {"query": "SELECT 1"}}}
    )
    resolved = instance.resolve_operator_input_values(SQL_PROVENANCE_ID)
    assert resolved["nodes"][1]["properties"]["query"] == "SELECT 1"


def test_nested_path_write_does_not_mutate_self_ap():
    """The write lands on the per-call dump, never on ``self.ap``; a second
    resolve is unaffected by the first."""
    ap = _ap_declaring_nodes_edges()
    instance = ApInstance.model_validate(
        {"ap": ap, "state": {TEXT_TO_SQL_ID: {"query": "SELECT 1"}}}
    )
    instance.resolve_operator_input_values(SQL_PROVENANCE_ID)

    assert instance.ap.nodes[1].properties.get("query") is None
    again = instance.resolve_operator_input_values(SQL_PROVENANCE_ID)
    assert again["nodes"][1]["properties"]["query"] == "SELECT 1"


def test_nested_path_into_missing_index_raises_value_error():
    """A mapping into a node index the AP does not have fails loudly, naming
    the offending path rather than silently inventing structure."""
    ap = _ap_declaring_nodes_edges()
    for edge in ap["edges"]:
        if edge.get("labels") == ["input"] and edge["to"] == SQL_PROVENANCE_ID:
            edge["properties"]["mapping"] = {
                "to['inputs']['nodes'][99]['properties']['query']": "from['query']"
            }
    instance = ApInstance.model_validate(
        {"ap": ap, "state": {TEXT_TO_SQL_ID: {"query": "SELECT 1"}}}
    )
    with pytest.raises(ValueError, match=r"\['nodes', 99, 'properties', 'query'\]"):
        instance.resolve_operator_input_values(SQL_PROVENANCE_ID)


# --- change 3: additional_inputs passthrough --------------------------------

def test_additional_inputs_forwards_names_the_manifest_cannot_know():
    """The magic operator declares only ``instruction``; the payload input beside
    it is named by ap-management's planner, per plan. Dropping it would leave the
    operator prompting an LLM with an instruction and no data."""
    manifest = _manifest(
        [{"name": "instruction", "type": "string", "required": True, "default": None}],
        additional_inputs=True,
    )

    filtered = _filter_inputs(
        {"instruction": "Explain the query.", "sql_query": "SELECT 1"}, manifest)

    assert filtered == {"instruction": "Explain the query.", "sql_query": "SELECT 1"}


def test_additional_inputs_still_enforces_declared_requirements():
    """Opting into extras does not weaken the declared contract."""
    manifest = _manifest(
        [{"name": "instruction", "type": "string", "required": True, "default": None}],
        additional_inputs=True,
    )

    with pytest.raises(OperatorExecutionError, match="missing required input 'instruction'"):
        _filter_inputs({"sql_query": "SELECT 1"}, manifest)


def test_additional_inputs_does_not_hand_over_the_ap_graph():
    """``nodes``/``edges`` are injected by the executor, not asked for by the AP.
    An operator that wanted the graph would declare it (see change 1) -- one that
    only wanted its undeclared *data* inputs must not get a whole AP as well."""
    instance = ApInstance.model_validate(
        {"ap": _base_ap(), "state": {TEXT_TO_SQL_ID: {"nl": "show me all users"}}}
    )
    resolved = instance.resolve_operator_input_values(TEXT_TO_SQL_ID)
    assert "nodes" in resolved and "edges" in resolved

    manifest = _manifest([], additional_inputs=True)

    assert _filter_inputs(resolved, manifest) == {"nl": "show me all users"}


def test_operators_without_additional_inputs_are_unaffected():
    """Regression guard: the default stays strict, declared-only filtering."""
    manifest = _manifest(
        [{"name": "instruction", "type": "string", "required": True, "default": None}])

    filtered = _filter_inputs(
        {"instruction": "Explain the query.", "sql_query": "SELECT 1"}, manifest)

    assert filtered == {"instruction": "Explain the query."}
