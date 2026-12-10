"""The activity that sends a finished run's metrics to MoMa."""
import json
from datetime import datetime, timezone

import httpx
import pytest

from ap_executor.services.executor.execution import (
    ExecutionResult,
    ExecutionStatus,
    OperatorResult,
    OperatorStatus,
)
from ap_executor.workflows.record_evaluation import record_evaluation_activity

record = record_evaluation_activity.__wrapped__

RESULT = ExecutionResult(
    status=ExecutionStatus.SUCCESS,
    workflow_instance_id="8d3f1c2a-6b4e-4f0a-9c71-2e5d8a14b730",
    ap_id="5c0f6a2e-1f0b-4c1e-9a51-000000000001",
    started_at=datetime(2026, 12, 10, 14, 2, 11, tzinfo=timezone.utc),
    duration_seconds=27.4,
    operators=[OperatorResult(
        operator_id="op-1", operator_name="Text to SQL", operator_labels=["Operator"],
        status=OperatorStatus.SUCCESS, result={"sql": "SELECT 1"}, duration_seconds=27.1,
    )],
)


def _moma(status_code: int, requests: list):
    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(status_code, json={"id": "eval-1"} if status_code == 201 else {})
    return lambda: httpx.AsyncClient(transport=httpx.MockTransport(handler))


@pytest.mark.asyncio
async def test_metrics_are_posted_to_moma_as_a_system_evaluation(monkeypatch):
    monkeypatch.setenv("MOMA_MANAGEMENT_URL", "http://moma:5000/")
    requests = []

    assert await record(None, RESULT, http_client_factory=_moma(201, requests)) == "eval-1"

    [request] = requests
    assert str(request.url) == f"http://moma:5000/api/v1/aps/{RESULT.ap_id}/evaluations"
    body = json.loads(request.content)
    assert body["dimension"] == "SystemEvaluation"
    assert body["execution_id"] == RESULT.workflow_instance_id
    assert json.loads(body["evaluation"]) == {
        "status": "success",
        "started_at": "2026-12-10T14:02:11Z",
        "duration_seconds": 27.4,
        # Timings and outcome only: the operator's output stays out of MoMa.
        "operators": [{"operator_id": "op-1", "operator_name": "Text to SQL",
                       "status": "success", "duration_seconds": 27.1, "error": None}],
    }


@pytest.mark.asyncio
async def test_an_ap_moma_does_not_know_is_not_recorded_and_does_not_raise(monkeypatch):
    monkeypatch.setenv("MOMA_MANAGEMENT_URL", "http://moma:5000")
    assert await record(None, RESULT, http_client_factory=_moma(404, [])) is None


@pytest.mark.asyncio
async def test_nothing_is_sent_without_a_moma_url(monkeypatch):
    monkeypatch.delenv("MOMA_MANAGEMENT_URL", raising=False)
    requests = []
    assert await record(None, RESULT, http_client_factory=_moma(201, requests)) is None
    assert requests == []
