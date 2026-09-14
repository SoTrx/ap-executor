"""Input validation against the operator's own declared `InputSpec`s -- the
last line of defense if the executor ever forwarded something malformed."""
from typing import Any, Dict, List

from ap_executor.domain.ap_instance import AP_GRAPH_INPUT_KEYS

from .config import InputSpec
from .errors import InputValidationFailed


def validate_inputs(
    payload: Dict[str, Any],
    specs: List[InputSpec],
    *,
    allow_additional: bool = False,
) -> Dict[str, Any]:
    """Resolve `payload` against declared `specs`, filling in defaults;
    raises `InputValidationFailed` listing every required-but-missing name.

    With `allow_additional`, undeclared keys are kept rather than dropped --
    runtime-instruction mode, where the payload input's name is chosen by the
    planner and so cannot appear in `specs`. Declared inputs keep their
    declaration order; extras follow in the order the request sent them.
    """
    resolved: Dict[str, Any] = {}
    missing: List[str] = []
    for spec in specs:
        if spec.name in payload:
            resolved[spec.name] = payload[spec.name]
        elif not spec.required:
            resolved[spec.name] = spec.default
        else:
            missing.append(spec.name)
    if missing:
        raise InputValidationFailed(missing)

    if allow_additional:
        # AP_GRAPH_INPUT_KEYS ("nodes"/"edges") are injected by the executor
        # (`ApInstance.resolve_operator_input_values`) as an *offer*, never a
        # request from the AP. The executor already withholds them from an
        # operator that only opted into undeclared inputs, but this operator
        # drops them again on its own: it is deployed independently of the
        # executor, and pasting a whole AP graph into an LLM prompt is an
        # expensive way to find out the two versions disagree.
        for name, value in payload.items():
            if name not in resolved and name not in AP_GRAPH_INPUT_KEYS:
                resolved[name] = value

    return resolved
