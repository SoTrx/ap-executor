"""Prompt templating: plain `str.format`, deliberately not Jinja2 (no new
dependency) or an f-string/eval scheme (arbitrary code execution risk).
Placeholder names are exactly the operator's declared `MAGIC_OPERATOR_INPUTS`
names, so the template is self-documenting from the manifest alone.
"""
import json
from typing import Any, Dict


def render_prompt(template: str, inputs: Dict[str, Any]) -> str:
    # Non-string values are JSON-encoded so an object input (e.g. an upstream
    # operator's whole response) reaches the model as JSON, not a Python repr.
    rendered = {
        name: value if isinstance(value, str) else json.dumps(value, ensure_ascii=False)
        for name, value in inputs.items()
    }
    try:
        return template.format(**rendered)
    except (KeyError, IndexError) as exc:
        raise ValueError(f"prompt template references an unresolved input: {exc}") from exc
