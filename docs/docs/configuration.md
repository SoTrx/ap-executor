# Configuration

This document describes how to configure the AP Executor service for different environments.

## Environment Variables

All variables have working defaults matching the underlying SDKs' own defaults, so nothing is strictly required to boot the service locally.

| Variable | Default | Description |
|---|---|---|
| `CONSUL_HTTP_ADDR` | `http://localhost:8500` | Consul agent address used for operator service discovery |
| `OIDC_TOKEN_URL` | *(unset)* | Keycloak token endpoint. Required only for operators whose manifest declares `execution.auth: bearer` |
| `OIDC_CLIENT_ID` | *(unset)* | The executor's service-account client id — required with `OIDC_TOKEN_URL` |
| `OIDC_CLIENT_SECRET` | *(unset)* | The executor's client secret — required with `OIDC_TOKEN_URL` |
| `OIDC_SCOPE` | `datagems` | Scope requested for the client-credentials token |
| `MOMA_MANAGEMENT_URL` | *(unset)* | moma-management base URL, where dataset-bound inputs read the dataset's connection. Required only for runs with `datasets` that call such an operator. The OIDC token above is sent if configured |
| `DATASET_DB_USERNAME` | *(unset)* | Database user for dataset-bound inputs — required with `MOMA_MANAGEMENT_URL`. Give it read-only rights: operators may run generated SQL with it |
| `DATASET_DB_PASSWORD` | *(unset)* | Its password — required with `MOMA_MANAGEMENT_URL` |
| `DAPR_RUNTIME_HOST` | `localhost` | Dapr sidecar host |
| `DAPR_GRPC_PORT` | `50001` | Dapr sidecar gRPC port |
| `DAPR_HTTP_PORT` | `3500` | Dapr sidecar HTTP port |
| `SYNC_EXECUTION_TIMEOUT_SECONDS` | `60` | How long `POST /aps/execute` blocks before returning 504 and pointing the caller at the async endpoint instead |
| `ROOT_PATH` | `""` | API root path when behind a reverse proxy |

Copy `.env.example` to `.env` and adjust as needed for your environment (e.g. pointing `CONSUL_HTTP_ADDR` at a real Consul cluster in production).

## Magic Operator (reference/test)

`magic_operator/` (see [Registering an Operator](operators.md#4-registering-an-operator-with-consul)) is a self-sufficient reference operator — no sidecar of any kind fronts it. It serves its own manifest, health check, and execute/start/poll endpoints all from one process. Run it with `uv run python magic_operator/main.py`.

Its declaration (name, version, inputs, execution mode, and where its prompt comes from — everything needed to both self-serve its manifest and behave correctly) is read from a single mounted YAML file given via `MAGIC_OPERATOR_CONFIG_PATH` — see `e2e/declarations/magic-echo-a.yaml` for an example. Note this declaration is **not** an `OperatorManifest` itself (`ap_executor/services/operator_resolver/manifest/manifest.py`) — it's `magic_operator`'s own input config (`OperatorDeclaration` in `magic_operator/config.py`), which `app.py` transforms into a real `OperatorManifest` at startup (`output_name` becomes the single entry in `outputs`; `prompt_template` is consumed internally and never appears in the served manifest). This keeps the operator's own contract one portable artifact (a Docker Compose bind mount today, a Kubernetes `ConfigMap` volume mount tomorrow) instead of several JSON-blob env vars. Because the manifest it serves is built from the same `execution_mode`/route constants it registers its routes with, there's no separate file to keep in sync. LLM provider credentials and runtime settings stay plain env vars (never put `LLM_API_KEY` in the mounted file — it's a secret, not manifest content):

| Variable | Default | Description |
|---|---|---|
| `MAGIC_OPERATOR_CONFIG_PATH` | *(required)* | Path to a mounted YAML file with `name`, `version`, `manifest_version`, `execution_mode`, `output_name`, `inputs`, and either `prompt_template` or `instruction_input` (see [Prompting modes](#prompting-modes)) |
| `MAGIC_OPERATOR_LLM_PROVIDER` | `mock` | `mock` (deterministic, no network — the CI default) or `litellm` (real LLM call, requires the `llm` extra) |
| `LLM_API_MODEL` | — | required when `MAGIC_OPERATOR_LLM_PROVIDER=litellm` — same variable name as [ap-management](https://github.com/datagems-eosc/ap-management)'s `LLM` client |
| `LLM_API_BASE` | *(unset)* | passed to `litellm.acompletion` |
| `LLM_API_KEY` | *(unset)* | omitted from the call entirely when unset — a secret, keep it out of the mounted config file |
| `LLM_SSL_VERIFY` | `true` | set to `false` for self-signed LLM endpoint certificates |
| `MAGIC_OPERATOR_LLM_TIMEOUT_SECONDS` | `30` | deadline for the operator's own LLM call. The `execution.timeout_seconds` it declares to the executor is derived from this, so raising it here is enough — the executor will not hang up before the model does |
| `MAGIC_OPERATOR_EXECUTION_TIMEOUT_SECONDS` | *(LLM timeout + 10s)* | overrides that derived value. Only needed when something in front of the operator imposes a shorter deadline of its own |
| `MAGIC_OPERATOR_ASYNC_POLL_CYCLES` | `1` | number of `GET /jobs/{id}` calls that report `"running"` before `"done"` (no real delay — a counter, kept fast for CI) |
| `MAGIC_OPERATOR_HOST` | `0.0.0.0` | bind host |
| `MAGIC_OPERATOR_PORT` | `9000` | bind port — the same address Consul registers (a Consul client agent alongside it in Compose, or Kubernetes Service Sync in production; see `operators.md`) |

### Prompting modes

The declaration picks one of two ways to answer "where does the prompt come from".

**Static** — `prompt_template` is written into the declaration and rendered against the operator's own declared inputs, whose names are the template's placeholders. One deployment does one fixed job:

```yaml
name: Explain SQL
version: "1.0.0"
output_name: explanation
prompt_template: "Explain in plain English what this SQL query does: {sql}"
inputs:
  - name: sql
    type: string
```

**Runtime-instruction** — `instruction_input` names an input that carries the prompt itself, delivered per request. One deployment serves every step, because the instruction is written per plan rather than per deployment:

```yaml
name: Magic Operator
version: "1.0.0"
output_name: response
instruction_input: instruction
```

That is all of it: naming the input is enough to declare it, so it reaches the served manifest and the executor forwards it. This is the shape [ap-management](https://github.com/datagems-eosc/ap-management)'s planner targets — it generates an `instruction` at plan time and returns it as an instantiation parameter, which the caller passes through as `ApInstance.state[<operator id>]["instruction"]`. `k8s/magic-operator/configmap-magic-operator.yaml` is this declaration packaged as a `ConfigMap`.

The prompt is then the instruction verbatim, followed by every *other* resolved input rendered as a `name:`-labelled block. The labels matter: the planner writes instructions that refer to the payload by the input name it chose (*"Explain the given `sql_query`..."*). A `prompt_template` may still be given to frame the two, but it can only reference `{instruction}` and `{inputs}` — the payload input names do not exist when the declaration is written. It defaults to:

```yaml
prompt_template: "{instruction}\n\n{inputs}"
```

Which brings up the part of this mode that is not local to the operator: **the payload input is never declared**. The planner names it after whichever upstream output the step consumes (`summary`, `sql_query`, …), so the name only exists once a plan does — long after this operator was deployed. Setting `instruction_input` therefore makes the served manifest declare `additional_inputs: true`, which tells the executor to forward inputs the manifest does not list (see [Registering an Operator](operators.md#2-serve-the-manifest)). Static declarations leave it `false` and keep the strict, declared-only contract.

Either way, a `prompt_template` that references something it cannot get is rejected at startup rather than on the first request that reaches the operator.

## Testing Configuration

Tests run entirely against mocks — an `httpx.MockTransport` for HTTP calls (Consul, manifests, operator invocations) and a fake Dapr workflow client for the API layer. No external services (Consul, Dapr sidecar, or otherwise) are needed to run the suite:

```bash
pytest tests/
```
