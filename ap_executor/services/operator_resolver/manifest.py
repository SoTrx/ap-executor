from typing import Annotated, Any, List, Literal, Optional, Union

from pydantic import BaseModel, Field


class DatasetBinding(BaseModel):
    """Asks the executor to fill an input from the dataset the AP runs against.

    An operator that reads a database needs its connection details, which a
    planned AP does not carry. With this on an input, the executor looks the
    run's dataset up and writes its connection into the input, rendered in the
    operator's own shape::

        inputs:
          - name: parameters
            type: object
            dataset:
              format: db_info   # how to render it, see services/datasets/formats.py
              key: db_info      # write it under parameters.db_info
    """
    format: str
    # Without a key, the rendered connection becomes the whole input.
    key: Optional[str] = None


class OperatorIOSpec(BaseModel):
    """A single declared operator input or output."""
    name: str
    type: str
    required: bool = True
    default: Optional[Any] = None
    dataset: Optional[DatasetBinding] = None


# Auth is a property of the operator, so it is declared in the operator's own
# manifest. "bearer" means the executor must attach a client-credentials token
# (minted from its own OIDC_* environment) to every call; "none" is the default
# and keeps every existing manifest working unchanged.
OperatorAuth = Literal["none", "bearer"]


# Per-call HTTP timeout in seconds. 30.0 matches the previously hardcoded value
# in the http strategies, so every manifest that doesn't set this keeps the
# exact same behaviour. An LLM-backed operator's response time is dominated by
# the model call itself and can legitimately run well past 30s regardless of how
# simple the request is - see the deployment repo's in-dataset-discovery README.
_DEFAULT_TIMEOUT_SECONDS = 30.0


class OperatorExecutionSyncSpec(BaseModel):
    mode: Literal["sync"]
    protocol: Literal["http"]
    endpoint: str
    auth: OperatorAuth = "none"
    timeout_seconds: float = _DEFAULT_TIMEOUT_SECONDS


class OperatorExecutionAsyncSpec(BaseModel):
    mode: Literal["async"]
    protocol: Literal["http"]
    start_endpoint: str
    poll_endpoint: str
    # The field carrying the job id in the start response. Defaults to "id";
    # ap-explanation returns "task_id". Descriptive of the operator's own API,
    # which is exactly what a manifest is for.
    id_field: str = "id"
    auth: OperatorAuth = "none"
    # Timeout for the initial start-the-job POST only.
    timeout_seconds: float = _DEFAULT_TIMEOUT_SECONDS
    # How long the workflow keeps polling before failing the operator with the
    # last status it saw. Without it, a job that never reaches a known terminal
    # status would be polled forever.
    max_duration_seconds: float = 3600.0


OperatorExecutionSpec = Annotated[
    Union[OperatorExecutionSyncSpec, OperatorExecutionAsyncSpec],
    Field(discriminator="mode"),
]


class OperatorManifest(BaseModel):
    """The `/.well-known/operator.yaml` contract every operator must serve."""
    manifest_version: str
    operator: str
    version: str
    execution: OperatorExecutionSpec
    inputs: List[OperatorIOSpec] = []
    outputs: List[OperatorIOSpec] = []
    # Opt-in escape hatch for an operator whose input *names* are only known at
    # plan time. The executor normally forwards exactly what `inputs` declares
    # and drops the rest; an operator that sets this also receives the AP node's
    # undeclared inputs verbatim (see `_filter_inputs`, workflows/operator_execution.py).
    #
    # This exists for the generic "magic" operator: ap-management's planner names
    # its payload input after the upstream output it consumes, so the *deployed*
    # operator cannot declare that name in advance -- only the `instruction`
    # carrying its runtime prompt. Defaults to False, so every operator that does
    # not ask for it keeps the strict, declared-only contract.
    additional_inputs: bool = False
