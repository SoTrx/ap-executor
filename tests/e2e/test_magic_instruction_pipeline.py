"""Submits the planner-shaped AP graph (e2e/magic_instruction_e2e.json) to a
real, running ap_executor over real HTTP.

This is ap-management's magic-operator contract exercised end to end: an
operator node named "Magic Operator" declaring an `instruction` supplied as an
instantiation parameter, plus a payload input named after the upstream output
it consumes (`summary`) -- a name the deployed operator's manifest cannot
declare, because the planner only chooses it once a plan exists.

It therefore proves the two halves of that contract together: the executor
forwarding an undeclared input to an operator that asked for `additional_inputs`
(`_filter_inputs`), and the operator prompting the model with the instruction it
was handed at run time rather than one baked into its declaration.
"""
import json
from pathlib import Path

import pytest

from magic_operator.llm.mock import MOCK_PREFIX
from magic_operator.prompt import render_prompt

FIXTURE_PATH = Path(__file__).parent.parent.parent / "e2e" / "magic_instruction_e2e.json"

ECHO_ID = "e0000000-0000-0000-0000-000000000002"
MAGIC_ID = "e0000000-0000-0000-0000-000000000004"

INSTRUCTION = "Rewrite the given summary as a single question."


@pytest.mark.e2e
def test_instruction_is_delivered_at_runtime_with_a_planner_named_payload(http_client, base_url):
    ap = json.loads(FIXTURE_PATH.read_text())
    body = {
        "ap": ap,
        "state": {
            ECHO_ID: {"topic": "solar power"},
            # Exactly how ap-management returns it: one instantiation parameter,
            # keyed by operator id, carrying the generated instruction.
            MAGIC_ID: {"instruction": INSTRUCTION},
        },
    }

    resp = http_client.post(f"{base_url}/api/v1/aps/execute", json=body)

    assert resp.status_code == 200
    result = resp.json()
    assert result["status"] == "success"
    by_id = {op["operator_id"]: op for op in result["operators"]}

    expected_summary = (
        f"{MOCK_PREFIX}{render_prompt('Summarize the topic: {topic}', {'topic': 'solar power'})}"
    )
    assert by_id[ECHO_ID]["result"] == {"summary": expected_summary}

    # The instruction verbatim, then the upstream value under the label the AP
    # graph gave it -- which is what the instruction refers to.
    assert by_id[MAGIC_ID]["status"] == "success"
    assert by_id[MAGIC_ID]["result"] == {
        "response": f"{MOCK_PREFIX}{INSTRUCTION}\n\nsummary:\n{expected_summary}"
    }


@pytest.mark.e2e
def test_missing_instruction_fails_the_magic_operator(http_client, base_url):
    """The instruction is the whole prompt: without it the operator must fail
    loudly rather than answer a question nobody asked."""
    ap = json.loads(FIXTURE_PATH.read_text())
    body = {"ap": ap, "state": {ECHO_ID: {"topic": "solar power"}}}

    resp = http_client.post(f"{base_url}/api/v1/aps/execute", json=body)

    assert resp.status_code == 200
    result = resp.json()
    assert result["status"] in ("error", "partial_success")
    by_id = {op["operator_id"]: op for op in result["operators"]}
    assert by_id[MAGIC_ID]["status"] == "error"
