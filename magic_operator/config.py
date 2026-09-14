"""Magic operator configuration: the operator's own declaration (name,
version, inputs, execution mode, prompt) lives in a single mounted
YAML file (``MAGIC_OPERATOR_CONFIG_PATH``) -- portable as-is to a Kubernetes
``ConfigMap`` volume mount. Deployment/runtime settings (LLM provider
credentials, bind host/port) stay plain env vars. Also defines the fixed
HTTP paths this operator serves in each execution mode -- these back both
the routes it registers AND the manifest it self-serves at
``GET /.well-known/operator.yaml`` (see `app.py`), so the two can never
drift apart.

The declaration picks one of two prompting modes:

* **static** -- ``prompt_template`` is written into the declaration and
  rendered against the operator's declared inputs. One deployment = one fixed
  job ("Text to SQL", "Explain SQL"). This is what ``e2e/declarations/`` and
  ``k8s/text-to-sql-pipeline/`` use.
* **runtime-instruction** -- ``instruction_input`` names an input carrying the
  prompt itself, written by ap-management's planner at plan time and delivered
  as an input value at run time. One deployment serves every step no catalogued
  AP covers. This is the mode the planner's "Magic Operator" node targets.
"""
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any, List, Literal, Mapping, Optional

import yaml
from pydantic import BaseModel, ValidationError

from .errors import MagicOperatorConfigError

SYNC_EXECUTE_PATH = "/execute"
ASYNC_START_PATH = "/jobs"
ASYNC_POLL_PATH = "/jobs/{job_id}"  # FastAPI route param; the manifest's poll_endpoint literal is "/jobs/{id}"

_VALID_EXECUTION_MODES = {"sync_http", "async_http"}

# In runtime-instruction mode the payload inputs are named by the planner, not
# by this operator, so a template cannot reference them by name. It gets these
# two placeholders instead: the instruction verbatim, and the payload rendered
# as labelled blocks (see `prompt.render_payload`) -- labelled because the
# planner's instruction refers to the payload by the input name it chose.
INSTRUCTION_TEMPLATE_KEYS = ("instruction", "inputs")
DEFAULT_INSTRUCTION_TEMPLATE = "{instruction}\n\n{inputs}"

# Headroom between the operator's own LLM deadline and the HTTP deadline it
# declares to the executor. Without it the two race: the executor would report
# its own timeout against the operator at the same moment the operator was
# about to report the model's, and the real cause (a slow model) would be lost.
_EXECUTION_TIMEOUT_HEADROOM_SECONDS = 10.0


class InputSpec(BaseModel):
    """Same shape as `OperatorIOSpec` (ap_executor/services/operator_resolver/manifest/manifest.py)."""
    name: str
    type: str
    required: bool = True
    default: Optional[Any] = None


class OperatorDeclaration(BaseModel):
    """The shape of the file `MAGIC_OPERATOR_CONFIG_PATH` points at."""
    name: str = "Magic Operator"
    version: str
    manifest_version: str = "0.1.0"
    execution_mode: Literal["sync_http", "async_http"] = "sync_http"
    output_name: str = "response"
    # Names the input carrying the prompt, switching the operator into
    # runtime-instruction mode. Left unset, the operator is a static one and
    # `prompt_template` is required.
    instruction_input: Optional[str] = None
    # Required in static mode; optional in runtime-instruction mode, where it
    # defaults to `DEFAULT_INSTRUCTION_TEMPLATE` and may only reference
    # `INSTRUCTION_TEMPLATE_KEYS`.
    prompt_template: Optional[str] = None
    inputs: List[InputSpec] = []


@dataclass(frozen=True)
class MagicOperatorConfig:
    operator_name: str
    version: str
    manifest_version: str
    inputs: List[InputSpec]
    output_name: str
    prompt_template: str
    # None in static mode. Set, it names the entry of `inputs` carrying the
    # prompt; every *other* resolved input is payload, including ones this
    # operator never declared (see `app.py` / `validation.validate_inputs`).
    instruction_input: Optional[str]
    execution_mode: Literal["sync_http", "async_http"]
    llm_provider: Literal["mock", "litellm"]
    llm_model: Optional[str]
    llm_api_base: Optional[str]
    llm_api_key: Optional[str]
    llm_ssl_verify: bool
    llm_timeout_seconds: float
    execution_timeout_seconds: float
    async_poll_cycles: int
    bind_host: str
    bind_port: int

    @property
    def accepts_additional_inputs(self) -> bool:
        """Whether the served manifest tells the executor to forward inputs this
        operator never declared.

        True exactly in runtime-instruction mode: the planner names the payload
        input after the upstream output the step consumes, so the name is only
        known once a plan exists -- long after this operator was deployed and its
        manifest written. In static mode the declared inputs are the whole
        contract and the strict, declared-only filtering still applies.
        """
        return self.instruction_input is not None


def _load_declaration(path: str) -> OperatorDeclaration:
    try:
        raw_text = Path(path).read_text()
    except OSError as exc:
        raise MagicOperatorConfigError(f"could not read MAGIC_OPERATOR_CONFIG_PATH '{path}': {exc}") from exc

    try:
        raw = yaml.safe_load(raw_text) or {}
    except yaml.YAMLError as exc:
        raise MagicOperatorConfigError(f"MAGIC_OPERATOR_CONFIG_PATH '{path}' is not valid YAML: {exc}") from exc

    execution_mode = raw.get("execution_mode", "sync_http")
    if execution_mode == "messaging":
        raise MagicOperatorConfigError(
            "execution_mode: messaging is reserved but unsupported: the AP Executor's "
            "ExecutionStrategyFactory only supports protocol='http' today, so a "
            "messaging-based operator could never actually be invoked (see docs/docs/operators.md)."
        )
    if execution_mode not in _VALID_EXECUTION_MODES:
        raise MagicOperatorConfigError(
            f"execution_mode must be one of {sorted(_VALID_EXECUTION_MODES)}, got '{execution_mode}'"
        )

    try:
        return OperatorDeclaration.model_validate(raw)
    except ValidationError as exc:
        raise MagicOperatorConfigError(f"config at '{path}' failed validation: {exc}") from exc


def _resolve_inputs(declaration: OperatorDeclaration) -> List[InputSpec]:
    """The declared inputs, with the instruction input added if it was left implicit.

    Naming `instruction_input` is enough to make it part of the contract: it has
    to appear in the served manifest for the executor to forward it at all, and a
    declaration that named it without listing it would otherwise fail at run time
    with the prompt silently empty. Declaring it explicitly still wins -- that is
    how a deployment makes it optional, or gives it a default.
    """
    if declaration.instruction_input is None:
        return declaration.inputs
    if any(i.name == declaration.instruction_input for i in declaration.inputs):
        return declaration.inputs
    return [InputSpec(name=declaration.instruction_input, type="string", required=True),
            *declaration.inputs]


def _resolve_prompt_template(declaration: OperatorDeclaration, inputs: List[InputSpec], path: str) -> str:
    """Pick the template for the declaration's mode and prove it renders.

    Rendering is checked here, at startup, rather than on the first request: a
    template naming an input that does not exist is a deployment mistake, and
    failing fast surfaces it while the pod is still starting instead of as a 500
    on the first AP that happens to reach this operator.
    """
    if declaration.instruction_input is not None:
        template = declaration.prompt_template or DEFAULT_INSTRUCTION_TEMPLATE
        placeholders = {key: "" for key in INSTRUCTION_TEMPLATE_KEYS}
        hint = (
            f"in runtime-instruction mode a prompt_template may only reference "
            f"{list(INSTRUCTION_TEMPLATE_KEYS)} -- the payload inputs are named by the "
            f"planner, not by this declaration"
        )
    else:
        if declaration.prompt_template is None:
            raise MagicOperatorConfigError(
                f"config at '{path}' must set either 'prompt_template' (static mode) or "
                f"'instruction_input' (runtime-instruction mode)"
            )
        template = declaration.prompt_template
        placeholders = {spec.name: "" for spec in inputs}
        hint = "a prompt_template may only reference the operator's own declared inputs"

    try:
        template.format(**placeholders)
    except (KeyError, IndexError) as exc:
        raise MagicOperatorConfigError(
            f"config at '{path}' has a prompt_template referencing {exc}: {hint}"
        ) from exc
    return template


def load_config(env: Optional[Mapping[str, str]] = None) -> MagicOperatorConfig:
    e = env if env is not None else os.environ

    config_path = e.get("MAGIC_OPERATOR_CONFIG_PATH")
    if not config_path:
        raise MagicOperatorConfigError("missing required environment variable 'MAGIC_OPERATOR_CONFIG_PATH'")
    declaration = _load_declaration(config_path)
    inputs = _resolve_inputs(declaration)
    prompt_template = _resolve_prompt_template(declaration, inputs, config_path)

    llm_provider = e.get("MAGIC_OPERATOR_LLM_PROVIDER", "mock")
    if llm_provider not in ("mock", "litellm"):
        raise MagicOperatorConfigError(f"MAGIC_OPERATOR_LLM_PROVIDER must be 'mock' or 'litellm', got '{llm_provider}'")

    llm_model = e.get("LLM_API_MODEL")
    if llm_provider == "litellm" and not llm_model:
        raise MagicOperatorConfigError("LLM_API_MODEL is required when MAGIC_OPERATOR_LLM_PROVIDER=litellm")

    llm_timeout_seconds = float(e.get("MAGIC_OPERATOR_LLM_TIMEOUT_SECONDS", "30"))

    return MagicOperatorConfig(
        operator_name=declaration.name,
        version=declaration.version,
        manifest_version=declaration.manifest_version,
        inputs=inputs,
        output_name=declaration.output_name,
        prompt_template=prompt_template,
        instruction_input=declaration.instruction_input,
        execution_mode=declaration.execution_mode,
        llm_provider=llm_provider,
        llm_model=llm_model,
        llm_api_base=e.get("LLM_API_BASE"),
        llm_api_key=e.get("LLM_API_KEY"),
        llm_ssl_verify=e.get("LLM_SSL_VERIFY", "true").lower() == "true",
        llm_timeout_seconds=llm_timeout_seconds,
        # Derived by default so raising the model deadline is one variable, not
        # two kept manually consistent; overridable for a deployment fronted by
        # a proxy with a shorter deadline of its own.
        execution_timeout_seconds=float(
            e.get(
                "MAGIC_OPERATOR_EXECUTION_TIMEOUT_SECONDS",
                llm_timeout_seconds + _EXECUTION_TIMEOUT_HEADROOM_SECONDS,
            )
        ),
        async_poll_cycles=int(e.get("MAGIC_OPERATOR_ASYNC_POLL_CYCLES", "1")),
        bind_host=e.get("MAGIC_OPERATOR_HOST", "0.0.0.0"),
        bind_port=int(e.get("MAGIC_OPERATOR_PORT", "9000")),
    )
