"""The AP execution orchestrator – a thin Dapr entrypoint delegating to the executor service.

Determinism note: this module must never perform I/O directly; the actual
per-operator execution logic lives in ``ap_executor.services.executor``.
"""
from datetime import timedelta, timezone
from json import dumps
from logging import getLogger
from typing import Dict, List, Optional

from dapr.ext.workflow import DaprWorkflowContext, RetryPolicy

from ap_executor.domain.ap_instance import ApInstance
from ap_executor.services.executor.execution import (
    ExecutionResult,
    ExecutionStatus,
    OperatorInvocationInput,
    OperatorResult,
    OperatorStatus,
)
from ap_executor.services.executor.execution_handle import ExecutionHandle
from ap_executor.workflows.operator_execution import (
    execute_operator_activity,
    poll_operator_activity,
)
from ap_executor.workflows.record_evaluation import record_evaluation_activity
from ap_executor.workflows.runtime import wfr

DEFAULT_RETRY_POLICY = RetryPolicy(
    first_retry_interval=timedelta(seconds=2),
    max_number_of_attempts=3,
    backoff_coefficient=2,
)
POLL_INTERVAL = timedelta(seconds=5)

# Cap on the serialized progress snapshot below. Dapr rewrites the whole custom
# status into the instance's state entry on every update, and the results carried
# here are LLM answers and SQL provenance blobs — exactly what should not be
# recopied once per operator. Over the cap the snapshot keeps the per-operator
# statuses, which is what live progress actually needs, and drops the values; the
# final ExecutionResult still returns them in full.
MAX_CUSTOM_STATUS_BYTES = 32 * 1024

logger = getLogger(__name__)


def _seconds_since(ctx: DaprWorkflowContext, since) -> float:
    """Elapsed time on the replay-safe clock: the start of the current episode,
    so a step that is polled is timed to within POLL_INTERVAL."""
    return round((ctx.current_utc_datetime - since).total_seconds(), 3)


def _operator_stub(operator, status: OperatorStatus) -> OperatorResult:
    """A value-less OperatorResult, for an operator that has not produced one yet."""
    props = operator.properties or {}
    return OperatorResult(
        operator_id=str(operator.id),
        operator_name=props.get("name", str(operator.id)),
        operator_labels=operator.labels,
        operator_version=props.get("version"),
        status=status,
    )


def _publish_progress(
    ctx: DaprWorkflowContext,
    ordered: List,
    done: Dict[str, OperatorResult],
    running_id: Optional[str] = None,
) -> None:
    """Publish an ExecutionResult-shaped snapshot as the workflow's custom status.

    ``GET /execute/async/{task_id}`` surfaces this while the workflow runs.
    Without it the only thing a caller can observe before completion is the
    scalar ``"running"``, so a UI has nothing to show for however long the AP
    takes — around a minute for a two-operator text-to-sql + provenance AP.

    The snapshot lists *every* operator, not just the ones that have run, so a
    caller holding only the task id still knows how many steps there are and
    where in the sequence execution currently is.
    """
    operators = [
        done.get(str(op.id)) or _operator_stub(
            op,
            OperatorStatus.RUNNING if str(op.id) == running_id
            else OperatorStatus.PENDING,
        )
        for op in ordered
    ]
    payload = {
        "status": ExecutionStatus.RUNNING.value,
        "operators": [o.model_dump(mode="json") for o in operators],
        "workflow_instance_id": ctx.instance_id,
    }
    serialized = dumps(payload)
    if len(serialized) > MAX_CUSTOM_STATUS_BYTES:
        for op in payload["operators"]:
            op["result"] = None
        serialized = dumps(payload)
    ctx.set_custom_status(serialized)


@wfr.workflow(name="ap_execution_workflow")
def ap_execution_workflow(ctx: DaprWorkflowContext, instance: ApInstance):
    """Orchestrates one AP instance execution by delegating to the configured executor."""

    ap_id = str(instance.ap.root.id)
    logger.info("AP with ID %s execution workflow started", ap_id)

    operators: List[OperatorResult] = []
    # Materialized once: iter_operators() is deterministic, and the progress
    # snapshots need the full sequence up front to report "step N of M".
    ordered = list(instance.iter_operators())
    done: Dict[str, OperatorResult] = {}
    started_at = ctx.current_utc_datetime

    try:
        # For each operator (in execution order)...
        for operator in ordered:
            op_id = str(operator.id)
            op_name = (operator.properties or {}).get("name", op_id)
            op_inputs = instance.resolve_operator_input_values(op_id)

            activity_input = OperatorInvocationInput(
                operator_id=op_id,
                operator_name=op_name,
                operator_version=(operator.properties or {}).get("version"),
                operator_labels=operator.labels,
                inputs=op_inputs,
                data_nodes=instance.data_nodes(op_id),
            )

            # Announce this operator as running before dispatching it. Doing it
            # here rather than after completion is what makes the snapshot
            # useful: the interesting window is precisely while it is in flight.
            _publish_progress(ctx, ordered, done, running_id=op_id)
            op_started_at = ctx.current_utc_datetime

            # Start the operator execution...
            raw = yield ctx.call_activity(
                execute_operator_activity,
                input=activity_input,
                retry_policy=DEFAULT_RETRY_POLICY
            )
            handle = ExecutionHandle.model_validate(raw)

            # And poll until it completes (or fails), for at most the manifest's
            # max_duration_seconds. ctx.current_utc_datetime is the replay-safe clock.
            polling_since = ctx.current_utc_datetime
            while not handle.done:
                waited = (ctx.current_utc_datetime - polling_since).total_seconds()
                if handle.max_duration_seconds is not None and waited >= handle.max_duration_seconds:
                    handle = handle.model_copy(update={"done": True, "error": (
                        f"no terminal status after {waited:.0f}s "
                        f"(last status: {handle.last_status!r}); known statuses are "
                        "done/completed/success and error/failed/failure")})
                    break
                yield ctx.create_timer(POLL_INTERVAL)
                raw = yield ctx.call_activity(
                    poll_operator_activity,
                    input=handle,
                    retry_policy=DEFAULT_RETRY_POLICY
                )
                handle = ExecutionHandle.model_validate(raw)

            # Once the operator is done, add its output in the state
            # so it can propagate to any downstream operators
            if isinstance(handle.output, dict):
                instance.state[str(operator.id)] = handle.output

            result = OperatorResult(
                operator_id=str(operator.id),
                operator_name=op_name,
                operator_labels=operator.labels,
                operator_version=(
                    operator.properties or {}).get("version"),
                status=OperatorStatus.SUCCESS if handle.success else OperatorStatus.ERROR,
                result=handle.output,
                error=handle.error,
                service_instance=handle.service_instance,
                execution_mode=handle.execution_mode,
                duration_seconds=_seconds_since(ctx, op_started_at),
            )
            operators.append(result)
            done[op_id] = result
            # Downstream operators would only run on a missing or error-shaped input.
            if not handle.success:
                break
    except Exception as e:
        # `operator` is always bound here: the for-loop assigns it before any
        # code in the body can raise, unlike `activity_input` (only built
        # after `resolve_operator_input_values`, which can itself raise) or
        # `op_name`/`op_inputs` from a prior iteration. Deriving everything
        # from `operator` avoids both an UnboundLocalError when the very
        # first operator fails during input resolution, and a stale
        # operator_version borrowed from whichever operator ran last.
        operators.append(OperatorResult(
            operator_id=str(operator.id),
            operator_name=(operator.properties or {}).get(
                "name", str(operator.id)),
            operator_labels=operator.labels,
            operator_version=(operator.properties or {}).get("version"),
            status=OperatorStatus.ERROR,
            error=str(e),
        ))
    result = ExecutionResult(
        status=_aggregate_status(operators),
        operators=operators,
        workflow_instance_id=ctx.instance_id,
        ap_id=ap_id,
        # Dapr's clock is UTC without a time zone; say so, or readers take it as local time.
        started_at=started_at.replace(tzinfo=timezone.utc),
        duration_seconds=_seconds_since(ctx, started_at),
    )
    # The run's metrics go to MoMa, which keeps the execution history. No retry:
    # a retried POST that had in fact succeeded would record the run twice.
    try:
        yield ctx.call_activity(record_evaluation_activity, input=result)
    except Exception as e:  # noqa: BLE001 - the activity is best effort, the result stands
        logger.warning("Recording run %s failed: %s", ctx.instance_id, e)
    return result


def _aggregate_status(operators: List[OperatorResult]) -> ExecutionStatus:
    if not operators:
        return ExecutionStatus.SUCCESS
    if all(o.status == OperatorStatus.ERROR for o in operators):
        return ExecutionStatus.ERROR
    if any(o.status == OperatorStatus.ERROR for o in operators):
        return ExecutionStatus.PARTIAL_SUCCESS
    return ExecutionStatus.SUCCESS
