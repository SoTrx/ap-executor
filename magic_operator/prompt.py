"""Prompt assembly: plain `str.format`, deliberately not Jinja2 (no new
dependency) or an f-string/eval scheme (arbitrary code execution risk).

In **static** mode the placeholder names are exactly the operator's declared
input names, so the template is self-documenting from the manifest alone.

In **runtime-instruction** mode the prompt is the `instruction` input value,
followed by the payload rendered as labelled blocks. The labels are load-bearing:
ap-management's planner writes instructions that refer to the payload by the
input name it chose ("Explain the given `sql_query`..."), and that name only
exists in the AP graph -- this operator learns it from the request body.
"""
import json
from typing import Any, Dict


def _as_text(value: Any) -> str:
    """Strings verbatim; anything else as JSON, so a list or dict input (e.g. an
    upstream operator's whole response) reaches the model as valid JSON instead
    of a Python repr with single quotes and `True`/`None`."""
    return value if isinstance(value, str) else json.dumps(value, ensure_ascii=False)


def render_prompt(template: str, inputs: Dict[str, Any]) -> str:
    try:
        return template.format(**{name: _as_text(value) for name, value in inputs.items()})
    except (KeyError, IndexError) as exc:
        raise ValueError(f"prompt template references an unresolved input: {exc}") from exc


def render_payload(payload: Dict[str, Any]) -> str:
    """Render payload inputs as ``name:``-labelled blocks, one per input."""
    return "\n\n".join(f"{name}:\n{_as_text(value)}" for name, value in payload.items())


def render_instruction_prompt(template: str, instruction: str, payload: Dict[str, Any]) -> str:
    """Build the prompt for runtime-instruction mode.

    `template` gets only `{instruction}` and `{inputs}` -- the payload input
    names are not known until the request arrives, so they cannot be referenced
    from a template written at deployment time.
    """
    return render_prompt(template, {"instruction": instruction, "inputs": render_payload(payload)})
