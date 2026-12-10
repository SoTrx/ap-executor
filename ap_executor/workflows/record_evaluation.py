"""Dapr activity: send a finished run's metrics to MoMa as a SystemEvaluation.

MoMa keeps one Evaluation per run on the AP it ran, which makes it the execution
history (``GET /aps?include_evaluations=true``). Best effort: the run's result is
already decided, so MoMa being unset, down, or not knowing the AP (a plan
composed on the fly and never saved, a 404) is logged and nothing more.
"""
import json
from logging import getLogger
from os import getenv
from typing import Callable, Optional

import httpx
from dapr.ext.workflow import WorkflowActivityContext

from ap_executor.services.executor.execution import ExecutionResult
from ap_executor.workflows.runtime import wfr

logger = getLogger(__name__)

# What a run tells MoMa: timings and outcome, not the operators' outputs (LLM
# answers, SQL rows), which can be large and stay in the workflow's own state.
_METRICS = {
    "status": True,
    "started_at": True,
    "duration_seconds": True,
    "operators": {"__all__": {"operator_id", "operator_name", "status", "duration_seconds", "error"}},
}


def evaluation_of(result: ExecutionResult) -> str:
    """The JSON string stored as the Evaluation's ``evaluation`` property."""
    return json.dumps(result.model_dump(mode="json", include=_METRICS))


@wfr.activity(name="record_evaluation")
async def record_evaluation_activity(
    ctx: WorkflowActivityContext,
    result: ExecutionResult,
    *,
    http_client_factory: Callable[[], httpx.AsyncClient] = httpx.AsyncClient,
) -> Optional[str]:
    """POST the run's metrics to MoMa; return the Evaluation id, or None if not recorded."""
    moma_url = getenv("MOMA_MANAGEMENT_URL")
    if not moma_url or not result.ap_id:
        return None
    try:
        async with http_client_factory() as http:
            resp = await http.post(
                f"{moma_url.rstrip('/')}/api/v1/aps/{result.ap_id}/evaluations",
                json={
                    "dimension": "SystemEvaluation",
                    "execution_id": result.workflow_instance_id,
                    "evaluation": evaluation_of(result),
                },
                timeout=10.0,
            )
            resp.raise_for_status()
            return resp.json()["id"]
    except Exception as e:  # noqa: BLE001 - never fails a run that already finished
        logger.warning("Run %s of AP %s not recorded in MoMa: %s",
                       result.workflow_instance_id, result.ap_id, e)
        return None
