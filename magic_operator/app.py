"""The magic operator ASGI app: serves its own manifest (self-sufficient --
no sidecar of any kind fronts it), validates its declared inputs, builds a
prompt from them, calls the configured LLM provider, and returns the response
as its single output. Serves either `sync_http` or `async_http` routes
depending on `MagicOperatorConfig.execution_mode`.

The prompt comes from one of two places, per `config.py`: a `prompt_template`
fixed at deployment time (static mode), or the value of the declared
`instruction_input` on the request itself (runtime-instruction mode), which is
how ap-management's planner drives one deployment through every step no
catalogued AP covers.
"""
from typing import Optional

import yaml
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse

from ap_executor.services.operator_resolver import OperatorManifest

from .config import (
    ASYNC_POLL_PATH,
    ASYNC_START_PATH,
    SYNC_EXECUTE_PATH,
    MagicOperatorConfig,
    load_config,
)
from .errors import InputValidationFailed
from .jobs import JobStore
from .llm.factory import build_llm_provider
from .prompt import render_instruction_prompt, render_prompt
from .validation import validate_inputs

MANIFEST_PATH = "/.well-known/operator.yaml"


def _build_manifest(cfg: MagicOperatorConfig) -> dict:
    """Derived from the exact same `execution_mode`/path constants the app
    registers its own routes with below -- consistent by construction, no
    separate declaration to drift out of sync."""
    # Declared to the executor so it never gives up on the call before this
    # operator gives up on the model -- see `_EXECUTION_TIMEOUT_HEADROOM_SECONDS`.
    # In async mode it bounds the start call only, which is where this operator
    # does the model call (see `jobs.py`).
    if cfg.execution_mode == "sync_http":
        execution = {
            "mode": "sync",
            "protocol": "http",
            "endpoint": SYNC_EXECUTE_PATH,
            "timeout_seconds": cfg.execution_timeout_seconds,
        }
    else:
        execution = {
            "mode": "async",
            "protocol": "http",
            "start_endpoint": ASYNC_START_PATH,
            "poll_endpoint": "/jobs/{id}",
            "timeout_seconds": cfg.execution_timeout_seconds,
        }
    manifest = OperatorManifest.model_validate({
        "manifest_version": cfg.manifest_version,
        "operator": cfg.operator_name,
        "version": cfg.version,
        "execution": execution,
        "inputs": [i.model_dump() for i in cfg.inputs],
        "outputs": [{"name": cfg.output_name, "type": "string", "required": True}],
        "additional_inputs": cfg.accepts_additional_inputs,
    })
    return manifest.model_dump(mode="json")


def create_app(config: Optional[MagicOperatorConfig] = None) -> FastAPI:
    cfg = config or load_config()
    manifest_yaml = yaml.safe_dump(_build_manifest(cfg))  # validated once at startup, fail fast
    llm = build_llm_provider(cfg)
    jobs = JobStore()

    app = FastAPI()

    @app.exception_handler(InputValidationFailed)
    async def _on_invalid_input(request: Request, exc: InputValidationFailed):
        return _validation_error_response(exc)

    @app.get(MANIFEST_PATH)
    async def get_manifest():
        return Response(content=manifest_yaml, media_type="application/yaml")

    @app.get("/health")
    async def health():
        return {"status": "ok"}

    async def _run(payload: dict) -> dict:
        resolved = validate_inputs(
            payload, cfg.inputs, allow_additional=cfg.accepts_additional_inputs
        )
        response = await llm.respond(_build_prompt(cfg, resolved))
        return {cfg.output_name: response}

    if cfg.execution_mode == "sync_http":

        @app.post(SYNC_EXECUTE_PATH)
        async def execute(request: Request):
            return await _run(await request.json())

    else:  # async_http

        @app.post(ASYNC_START_PATH)
        async def start(request: Request):
            result = await _run(await request.json())
            job_id = jobs.create(result, cfg.async_poll_cycles)
            return {"id": job_id}

        @app.get(ASYNC_POLL_PATH)
        async def poll(job_id: str):
            status, result = jobs.poll(job_id)
            if status == "running":
                return {"status": "running"}
            return {"status": "done", "result": result}

    return app


def _build_prompt(cfg: MagicOperatorConfig, resolved: dict) -> str:
    """Render the prompt for whichever mode the declaration selected.

    In runtime-instruction mode the instruction is *removed* from the resolved
    inputs before they are rendered as the payload: it is the prompt, not data
    to be operated on, and repeating it under an `instruction:` label would read
    to the model as part of the input.
    """
    if cfg.instruction_input is None:
        return render_prompt(cfg.prompt_template, resolved)

    payload = dict(resolved)
    # `or ""`: a declaration is free to make the instruction optional, and
    # `None` would otherwise be formatted into the prompt as the text "None".
    instruction = payload.pop(cfg.instruction_input) or ""
    return render_instruction_prompt(cfg.prompt_template, instruction, payload)


def _validation_error_response(exc: InputValidationFailed):
    return JSONResponse(
        status_code=422,
        content={"error": "invalid_input", "missing": exc.missing, "message": exc.message},
    )
