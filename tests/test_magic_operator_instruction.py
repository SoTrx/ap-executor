"""Runtime-instruction mode end to end through the magic operator's own ASGI app.

This is the contract ap-management's planner emits (`MagicOperatorBuilder`):
an operator node declaring `instruction` -- written at plan time, delivered as
an input value at run time -- plus a payload input whose *name* the planner
chooses per plan, after this operator was deployed.

The mock LLM provider echoes the rendered prompt, so asserting on the response
is asserting on the exact prompt the model would have been given.
"""
import pytest
from fastapi.testclient import TestClient

from magic_operator.app import create_app
from magic_operator.config import load_config
from magic_operator.llm.mock import MOCK_PREFIX

DECLARATION_YAML = """\
name: Magic Operator
version: "1.0.0"
execution_mode: sync_http
output_name: response
instruction_input: instruction
"""

INSTRUCTION = "Explain the given sql_query in plain English."


@pytest.fixture
def client(tmp_path):
    path = tmp_path / "declaration.yaml"
    path.write_text(DECLARATION_YAML)
    with TestClient(create_app(load_config({"MAGIC_OPERATOR_CONFIG_PATH": str(path)}))) as c:
        yield c


def _prompt_of(response) -> str:
    assert response.status_code == 200, response.text
    body = response.json()["response"]
    assert body.startswith(MOCK_PREFIX)
    return body[len(MOCK_PREFIX):]


def test_undeclared_payload_input_reaches_the_prompt(client):
    """`sql_query` appears in no manifest -- the planner invented it to match the
    upstream output. It still has to reach the model, labelled by that name,
    because the instruction refers to it by that name."""
    prompt = _prompt_of(client.post(
        "/execute",
        json={"instruction": INSTRUCTION, "sql_query": "SELECT * FROM students"},
    ))

    assert prompt == f"{INSTRUCTION}\n\nsql_query:\nSELECT * FROM students"


def test_instruction_is_not_repeated_as_payload(client):
    """It is the prompt, not data to operate on."""
    prompt = _prompt_of(client.post(
        "/execute", json={"instruction": INSTRUCTION, "sql_query": "SELECT 1"}))

    assert prompt.count(INSTRUCTION) == 1
    assert "instruction:" not in prompt


def test_several_payload_inputs_are_each_labelled(client):
    prompt = _prompt_of(client.post(
        "/execute",
        json={"instruction": INSTRUCTION, "sql_query": "SELECT 1", "dialect": "postgres"},
    ))

    assert "sql_query:\nSELECT 1" in prompt
    assert "dialect:\npostgres" in prompt


def test_non_string_payload_is_json_encoded(client):
    """A Python repr (`{'a': True}`) would reach the model as invalid JSON."""
    prompt = _prompt_of(client.post(
        "/execute", json={"instruction": INSTRUCTION, "rows": [{"id": 1, "ok": True}]}))

    assert '[{"id": 1, "ok": true}]' in prompt


def test_ap_graph_is_never_prompted(client):
    """`nodes`/`edges` are injected by the executor as an offer, not requested by
    the AP. An older executor forwarding them anyway must not end up pasting a
    whole AP graph into the prompt."""
    prompt = _prompt_of(client.post(
        "/execute",
        json={
            "instruction": INSTRUCTION,
            "sql_query": "SELECT 1",
            "nodes": [{"id": "n1"}],
            "edges": [],
        },
    ))

    assert prompt == f"{INSTRUCTION}\n\nsql_query:\nSELECT 1"


def test_missing_instruction_is_a_validation_error(client):
    """Better a 422 naming the missing input than an empty prompt and a
    plausible-looking answer to nothing."""
    resp = client.post("/execute", json={"sql_query": "SELECT 1"})

    assert resp.status_code == 422
    assert resp.json()["missing"] == ["instruction"]
