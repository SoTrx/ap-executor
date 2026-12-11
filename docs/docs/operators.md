# Registering an Operator

An **operator** is an independently-deployed microservice. The AP Executor never bundles or hosts operator code — it discovers a healthy instance via Consul, fetches a small self-description manifest from it, and calls it over HTTP. This page covers everything an operator implementation must do to be discoverable and invokable, and how it gets referenced from an AP graph.

## How an operator gets called (end to end)

For each `Operator` node in the AP graph, in topological order (`ApInstance.iter_operators()`, `domain/ap_instance.py`), the workflow orchestrator (`workflows/ap_execution.py::ap_execution_workflow`) does the following, entirely inside the Dapr activity `execute_operator_activity` (`workflows/operator_execution.py`) so the orchestrator itself stays I/O-free:

1. **Resolve inputs** — `instance.resolve_operator_input_values(operator_id)` merges the caller-supplied parameters for this operator with any values wired in from upstream operators via the graph's `input`/`output` edges (see [Wiring into an AP graph](#3-wiring-into-an-ap-graph)).
2. **Resolve the operator** — `OperatorResolver.resolve(operator_name, operator_version)` (`services/operator_resolver/resolver.py`):
   - looks up a healthy instance in Consul by service name (`OperatorResolver.find_instance`);
   - fetches that instance's manifest at `GET {base_url}/.well-known/operator.yaml` (`fetch_manifest`, same file).
3. **Pass data nodes** — a node wired to the operator by an `input` edge without a mapping (a dataset, for instance) becomes the value of the declared input whose `type` is one of the node's labels, or a parent type of it (see [Data inputs](#data-inputs)).
4. **Filter inputs to the manifest's declared contract** — `_filter_inputs` (`workflows/operator_execution.py`) drops any resolved input the manifest doesn't declare, and fills in declared defaults. If a required input (no default) is still missing, the operator fails at once with `missing required input(s): ...` and is not called. This is the only validation the executor does on inputs before calling the operator. An operator whose manifest sets `additional_inputs: true` additionally receives the undeclared ones (see below).
5. **Dispatch via the manifest's declared execution mode** — `strategy_for(mode, protocol)` (`services/executor/strategies/__init__.py`) picks `HttpSyncExecutionStrategy` or `HttpAsyncPollingExecutionStrategy`, which calls the operator over HTTP.
6. **Poll until done** (async operators only) — the orchestrator itself owns the polling cadence (`POLL_INTERVAL = 5s`, `workflows/ap_execution.py`), calling the `poll_operator_activity` activity on a Dapr timer until the handle reports `done`, or until the manifest's `max_duration_seconds` runs out. This is intentional: polling from inside the orchestrator (rather than blocking one activity call for the operator's whole duration) means a slow operator never ties up a worker slot, and each poll re-resolves nothing — it just re-checks the same job via the handle it already has.
7. **Propagate the result** — on completion, the operator's output dict is written into `instance.state[operator_id]`, making it available to any downstream operator resolved later in the same run, and an `OperatorResult` (success or error) is appended to the execution's result list. A failed operator ends the run: the ones after it would only get a missing or error-shaped input.

None of this is operator-specific configuration on the executor side — an operator becomes callable purely by satisfying the contract below.

## 1. Register the service instance in Consul

The executor only **reads** Consul (`OperatorResolver`, `services/operator_resolver/resolver.py`) — every operator implementation is expected to **self-register** (e.g. via its own sidecar or startup hook) as a Consul service that passes its health check.

The service name Consul is queried under is derived from the AP graph's `Operator` node `properties.name` (e.g. `"Text to SQL"`), slugified by `consul_service_name`:

```python
re.sub(r"[^a-z0-9]+", "-", name.strip().lower()).strip("-")
# "Text to SQL" -> "text-to-sql"
```

So an operator whose AP node is named `"Text to SQL"` must register in Consul as service `text-to-sql`. This is the load-bearing name — the manifest's own `operator` field (see below) is descriptive only (used in error messages), it is **not** looked up.

If the AP graph pins a `version` on the operator node, resolution filters Consul results with `Service.Meta.version == "<version>"` — so register that version in the instance's `Service.Meta`. The version may only hold letters, digits and `_ . + -`. When nothing matches, the error names the Consul service it queried and says whether healthy instances exist without that version. Without a pinned version, the resolver picks at random among all healthy instances for that service name (no "latest wins" logic).

## 2. Serve the manifest

Every operator instance must serve its manifest at:

```
GET {base_url}/.well-known/operator.yaml
```

returning YAML matching `OperatorManifest` (`services/operator_resolver/manifest.py`):

```python
class OperatorIOSpec(BaseModel):
    name: str
    type: str
    required: bool = True
    default: Optional[Any] = None

class OperatorManifest(BaseModel):
    manifest_version: str
    operator: str
    version: str
    execution: OperatorExecutionSpec       # see below — discriminated on "mode"
    inputs: List[OperatorIOSpec] = []
    outputs: List[OperatorIOSpec] = []
    additional_inputs: bool = False
```

`inputs`/`outputs` here describe the operator's own contract (used for input filtering/defaults, see step 4 above); they should match — but are validated independently from — the `inputs`/`outputs` declared on the operator's node in the AP graph itself (used for dataflow wiring between operators, see below).

### Data inputs

An input typed with a node label rather than a JSON type takes a whole node of the AP graph. The usual case is a database:

```yaml
inputs:
  - name: question
    type: string
  - name: db
    type: RelationalDatabase
```

The AP carries the database node, wired to the operator by an `input` edge **without a mapping** (ap-management's `/plan` adds both):

```json
{"from": "<RelationalDatabase node id>", "to": "<operator id>", "labels": ["input"]}
```

Before calling the operator, the executor (`_bind_data_nodes`, `workflows/operator_execution.py`) writes that node into the input whose `type` is one of its labels, as it is in the graph (`{"id", "labels", "properties"}`).

The type can also be one of moma's parent data types, which no node carries as a label: `StructuredData` takes a `RelationalDatabase`, `CsvSet`, `JSONSet` or `XMLSet` node, `UnstructuredData` a `TextSet`, `PDFSet`, `ImageSet` or `VideoSet` node (`ap_executor/domain/data_types.py`). An operator that reads several kinds of dataset declares one such input and looks at the node's labels, as Text to SQL and Execute SQL do with `source: StructuredData`.

- A node no input is typed for is not sent. Operators that declare `nodes`/`edges` still see it there (ap-explanation reads its database this way).
- Like a mapped edge, the node wins over a value the caller sent.
- Two nodes that fit the same input fail the operator at once: the edge cannot say which one is meant.

The node holds no credentials. An operator that reads the database gets them from its own environment and finds the data from the node's properties (for a `RelationalDatabase`: the database `name` and its `schema`).

### `additional_inputs` — for operators whose input names aren't known until plan time

Default `false`: the executor forwards exactly what `inputs` declares and drops the rest, which is what every ordinary operator wants. Setting it `true` also forwards the resolved inputs the manifest does *not* list, taking the AP graph node as the authority on their names.

This exists for **generic** operators, which cannot declare their input names in advance because those names don't exist yet when the operator is deployed. The concrete case is ap-management's magic operator: its manifest declares only the `instruction` carrying the prompt it is given at run time, while the payload input beside it is named per plan, after whichever upstream output that step consumes. Without this the executor would drop the payload and the operator would prompt an LLM with an instruction and no data.

Two things stay unchanged when it is set:

- **Declared inputs are still enforced.** A declared-required input with no default still fails the operator before the call; `additional_inputs` adds names, it does not relax the contract.
- **The AP graph is not part of the passthrough.** The `nodes`/`edges` the executor offers every operator (see [Wiring into an AP graph](#3-wiring-into-an-ap-graph)) are injected by the executor, not requested by the AP, so an operator only gets them by declaring them explicitly. Otherwise every generic operator would be handed a whole AP it never asked for.

`magic_operator/` sets it from its own declaration — see [Prompting modes](configuration.md#prompting-modes).

### Execution modes

`execution` is a discriminated union on `mode`:

**`sync`** — a single call that returns the result immediately:

```json
{"mode": "sync", "protocol": "http", "endpoint": "/execute"}
```

The executor does `POST {base_url}{endpoint}` with the filtered inputs as the JSON body. A 2xx response's JSON object **is** the operator's output, with one exception: if it carries a `status` from the failure list below (`error`, `failed`, `failure`), the operator failed, and its `error` (or `message`) becomes the error.

### Errors and retries (both modes)

| The operator answers | The executor |
|---|---|
| 5xx, 408, 429, or the connection drops | raises, so Dapr retries the activity (3 attempts) |
| any other 4xx | fails the operator at once with `HTTP <code>: <body>`; a retry would get the same answer |
| a body that is not JSON, or JSON that is not an object (a list, a string) | fails the operator at once, saying what it got |
| a failed `status` | fails the operator at once with its `error` (or `message`) |

Statuses are compared case-insensitively: `SUCCESS` and `success` mean the same.

An optional `timeout_seconds` (float, default `30.0`) sets the per-call HTTP timeout for that `POST`. Leave it unset and the behaviour is identical to before the field existed; raise it for operators whose response time is legitimately long and outside their control — e.g. an LLM-backed operator where the model call dominates latency regardless of how simple the request is.

**`async`** — a start+poll job pattern:

```json
{
  "mode": "async",
  "protocol": "http",
  "start_endpoint": "/jobs",
  "poll_endpoint": "/jobs/{id}"
}
```

- `POST {base_url}{start_endpoint}` with the filtered inputs; the response body must be a JSON object carrying the job id, in `"id"` by default or in the field named by `id_field` (e.g. `id_field: task_id`). Without it the operator fails at once. An optional `timeout_seconds` (float, default `30.0`) bounds this start call only.
- `max_duration_seconds` (float, default `3600`) bounds the whole poll loop. When it runs out the operator fails with `no terminal status after <N>s (last status: '<status>')`, so a status word the executor does not know shows up in the error instead of polling forever.
- The executor then polls `GET {base_url}{poll_endpoint.format(id=job_id)}` (i.e. `poll_endpoint` must contain a literal `{id}` placeholder) on its own `POLL_INTERVAL` cadence, not the operator's.
- Each poll response is JSON with a `"status"` field:

  | `status` | Meaning | Also read from the response |
  |---|---|---|
  | `done`, `completed`, `success` | terminal success | `"result"` → becomes the operator's output; it must be a JSON object |
  | `error`, `failed`, `failure` | terminal failure | `"error"` (or `"message"`) → becomes the operator result's error message |
  | anything else (e.g. `"running"`, `"pending"`) | still running | *(polled again after `POLL_INTERVAL`, until `max_duration_seconds`)* |

  Status words are compared lower-cased. `failure` is Celery's spelling.

Currently only `protocol: "http"` is supported for either mode; the manifest schema rejects anything else. A new protocol would mean a new strategy class and one more entry in `STRATEGIES` (`services/executor/strategies/__init__.py`).

## 3. Wiring into an AP graph

An operator is referenced from an AP graph as a node:

```json
{
  "id": "1de6e343-6952-4361-a17f-e4a9f1eaeae2",
  "labels": ["Text_To_SQL_Operator", "Operator"],
  "properties": {
    "name": "Text to SQL",
    "version": "1.0.0",
    "inputs": [{"name": "nl", "type": "string", "required": true}],
    "outputs": [{"name": "query", "type": "string", "required": true}]
  }
}
```

- `labels` must include `"Operator"` — that's what `ApInstance.iter_operators()` filters on. The more specific label (`Text_To_SQL_Operator` here) is carried through into `OperatorResult.operator_labels` but otherwise unused by the executor.
- `properties.name` is the operator name resolved against Consul (see step 1) — this is the field that actually has to match a registered service.
- `properties.version`, if present, pins the Consul lookup to that `Service.Meta.version`.
- `properties.inputs`/`outputs` describe the operator's contract at the graph level, for documentation and for the dataflow edges below to reference by name.

It must be connected to the AP root node by a `consist_of` edge, and — for a multi-operator AP — ordered relative to other operators with `follows` edges (an AP whose `follows` edges form a loop is rejected with a 422), and wired to its data sources with `input`/`output` edges:

```json
{"from": "<ap-id>", "to": "<operator-id>", "labels": ["consist_of"]},
{"from": "<downstream-op-id>", "to": "<upstream-op-id>", "labels": ["follows"]}
```

A downstream operator's input can come from:

- **A caller-supplied parameter** — placed directly in `state[operator_id]` on the `ApInstance` at execution time; no edge needed.
- **Another operator's output** — an `output` edge from the producing operator to an intermediate `ResultType` node, and an `input` edge from that `ResultType` node to the consuming operator, each carrying a `properties.mapping` of `{target_expr: source_expr}` (e.g. `{"to['inputs']['sql']": "from['outputs']['query']"}`) — see `fixtures/composed/06_07.json` for a full worked example. Values wired in this way override a same-named caller parameter.
- **A data node** — an `input` edge without a mapping from a node such as a `RelationalDatabase`: the whole node goes to the input typed with its label or a parent type (see [Data inputs](#data-inputs)).

## 4. Registering an operator with Consul

There is no sidecar or registration library shipped from this repo — an operator serves its own manifest directly (step 2 above) and registers with Consul using whichever native mechanism fits the deployment environment. This repo's own reference operator (`magic_operator/`) is fully self-sufficient this way: it serves its manifest, a `GET /health` liveness endpoint, and its execute/start/poll endpoints all from the same process, with nothing fronting it.

**On Kubernetes (production target)**: an operator is a plain Deployment + Service — no sidecar container, no service-mesh injection needed. Registration is handled by **consul-k8s Service Sync** (`syncCatalog` in the Consul Helm chart), a cluster-level prerequisite enabled once by whoever installs Consul-on-Kubernetes, not per-operator app code. Service Sync mirrors ordinary Kubernetes Services into Consul's catalog automatically (each pod endpoint becomes a Consul service instance), which is the sanctioned mechanism for exactly this "plain Service, no mesh" case — see [HashiCorp's Service Sync docs](https://developer.hashicorp.com/consul/docs/register/service/k8s/service-sync). (Consul's Kubernetes `Registration` CRD is a different, narrower mechanism for genuinely *external*, non-Kubernetes nodes — not applicable to in-cluster operator pods.) The operator's `GET /health` should be wired to its container's readiness probe so Kubernetes' own health signal flows through to Consul.

This was verified against a real cluster (`kind` + the `hashicorp/consul` Helm chart, `syncCatalog.enabled=true`, `connectInject.enabled=false`). `k8s/` holds the operator ConfigMaps used on the GRICAD cluster. Three things turned out to matter in practice that weren't obvious from the documentation alone:

- **The `consul.hashicorp.com/service-name` annotation on the Service is required, not optional.** Without it, Service Sync registers the service as `<name>-<namespace>` (e.g. `magic-echo-a-default`) rather than the plain name — controlled by the chart's `syncCatalog.addK8SNamespaceSuffix`, which defaults to `true`. Since the AP graph node's slugified `properties.name` must match the Consul service name exactly, every operator's Service needs this annotation set to its intended slug.
- **Health status is a single synthetic "Kubernetes Readiness Check"**, not a Consul-executed HTTP check — Service Sync just reflects the Pod's own `Ready` condition into Consul as one check. This confirms the readiness-probe wiring above is sufficient and is the *only* health signal that reaches Consul this way (there's no separate `interval`/`timeout`/`deregister_critical_service_after` to configure, unlike the Compose Consul-agent path).
- **Service Sync cannot set custom `Service.Meta` fields (no `version`, no arbitrary metadata).** Its `Meta` is fixed, auto-generated Kubernetes bookkeeping (`external-k8s-ns`, `external-k8s-ref-name`, etc.) — there is no Helm value or annotation to inject a `version` key. This means **AP graph nodes with a pinned `properties.version` will not resolve correctly against a Service-Sync-registered Kubernetes operator** — the resolver's `Service.Meta.version == "<version>"` filter matches nothing, since the field is simply absent, and the operator would appear unresolvable rather than resolved-to-the-wrong-version. Version pinning on Kubernetes needs a different mechanism (e.g. deploying distinct Consul service names per version and picking one via the AP graph node's `properties.name` instead of `properties.version`) — there's no drop-in equivalent to the Compose path's free-form `Meta` today.

**On Docker Compose (local/debug/e2e only)**: run a plain Consul client agent (the official `hashicorp/consul` image, `agent -client`, joined to the Consul server via `-retry-join`) alongside each operator, with a mounted service-definition file declaring its name, address:port, and an HTTP health check — the agent registers and health-checks purely from that file, no custom code. See `e2e/consul-services/*.hcl` and `e2e/docker-compose.yml` for a complete working example with four operators.

## Minimal reference implementation

Any HTTP framework works — the only requirements are the manifest endpoint and whatever `execution` declares. A minimal sync operator in FastAPI:

```python
import yaml
from fastapi import FastAPI, Response

app = FastAPI()

MANIFEST_YAML = yaml.safe_dump({
    "manifest_version": "0.1.0",
    "operator": "Text to SQL",
    "version": "1.0.0",
    "execution": {"mode": "sync", "protocol": "http", "endpoint": "/execute"},
    "inputs": [{"name": "nl", "type": "string", "required": True}],
    "outputs": [{"name": "query", "type": "string", "required": True}],
})

@app.get("/.well-known/operator.yaml")
async def manifest():
    return Response(content=MANIFEST_YAML, media_type="application/yaml")

@app.post("/execute")
async def execute(payload: dict):
    return {"query": f"SELECT * FROM students WHERE {payload['nl']}"}
```

...and an async one:

```python
JOBS: dict[str, dict] = {}

MANIFEST_YAML = yaml.safe_dump({
    "manifest_version": "0.1.0",
    "operator": "Long Running Op",
    "version": "1.0.0",
    "execution": {
        "mode": "async", "protocol": "http",
        "start_endpoint": "/jobs", "poll_endpoint": "/jobs/{id}",
    },
    "inputs": [...],
    "outputs": [...],
})

@app.get("/.well-known/operator.yaml")
async def manifest():
    return Response(content=MANIFEST_YAML, media_type="application/yaml")

@app.post("/jobs")
async def start(payload: dict):
    job_id = "job-1"
    JOBS[job_id] = {"status": "running"}
    background_task(job_id, payload)  # flips JOBS[job_id] to {"status": "done", "result": {...}}
    return {"id": job_id}

@app.get("/jobs/{job_id}")
async def poll(job_id: str):
    return JOBS[job_id]
```

(`tests/conftest.py`'s `_make_sync_operator_app` / `_make_async_operator_app` build exactly these shapes as dummy in-process apps for the integration tests — a useful reference for the exact request/response cycle the executor expects.)

Finally, register the running instance in Consul under the slugified operator name (step 1) with a passing health check, and the AP Executor will be able to discover, resolve, and invoke it — no code change or configuration on the executor side is needed to add a new operator.

## `magic_operator/` — a fuller reference/test operator

`magic_operator/` is a more complete reference operator than the minimal examples above: it self-serves its own manifest (built from its declaration at startup, always consistent with the routes it actually registers — see step 4 above), validates its declared inputs, renders a customizable prompt template against them, calls an LLM through a pluggable provider (a deterministic `mock` provider by default — no network, no secrets, no cost — or a real `litellm`-backed provider as an opt-in extra), and returns the response as its single output. Its declaration — name, version, inputs, `execution_mode` (`sync_http` or `async_http`), prompt template — lives in a mounted YAML file (`MAGIC_OPERATOR_CONFIG_PATH`) — see `docs/docs/configuration.md` for the full reference. It's fully self-sufficient: no sidecar of any kind fronts it, just a Consul client agent alongside it in the Compose e2e stack (step 4 above).

Its declaration also selects where its prompt comes from: a `prompt_template` fixed at deployment time, or an `instruction_input` whose value carries the prompt per request — the mode ap-management's planner drives, and the one that makes it set `additional_inputs` on its manifest. See [Prompting modes](configuration.md#prompting-modes).

It's used by the CI end-to-end test suite (`tests/e2e/`, `e2e/docker-compose.yml`) to exercise the executor's full HTTP contract for real — real Consul, real Dapr workflow, real HTTP, multiple operators wired together in one AP graph (`e2e/magic_e2e.json`) — proving the executor and multi-operator dataflow wiring work together for real, not just against in-process fakes. A second graph (`e2e/magic_instruction_e2e.json`) covers the planner's magic-operator contract: an instruction delivered as an instantiation parameter, and a payload input named after the upstream output it consumes. See `docs/docs/development.md` for how to run it locally.

## Checklist

- [ ] Service registers in Consul as `<slug of the AP node's "name" property>`, with a passing health check (and `Service.Meta.version` if the AP pins a version).
- [ ] `GET /.well-known/operator.yaml` returns a valid `OperatorManifest` (`manifest_version`, `operator`, `version`, `execution`, `inputs`, `outputs`) as YAML.
- [ ] If — and only if — the operator is generic and its input names are chosen per AP rather than at deployment time, the manifest sets `additional_inputs: true`.
- [ ] `execution.timeout_seconds` is raised above the default `30.0` if the operator's own work (an LLM call, say) can legitimately outlast it.
- [ ] `execution.mode`/`protocol` is `sync`/`http` or `async`/`http` (the only two currently supported).
- [ ] Sync: `execution.endpoint` returns the output as a JSON object on 2xx, and reports a soft failure with `{"status": "error", "error": ...}` rather than a 2xx that looks like output.
- [ ] Errors a retry cannot fix (bad input) answer 4xx; transient ones answer 5xx, or 429 when rate-limited.
- [ ] Async: `execution.start_endpoint` returns `{"id": ...}` (or sets `id_field`); `execution.poll_endpoint` contains a literal `{id}` placeholder and returns `{"status": ..., "result": {...}}` / `{"status": ..., "error": ...}` using the status vocabulary above; `max_duration_seconds` covers the longest job.
- [ ] The AP graph's `Operator` node declares matching `inputs`/`outputs` and is wired in with `consist_of`/`follows`/`input`/`output` edges as needed.
- [ ] The operator serves `GET /health` returning 2xx, wired to whatever health check Consul (or Kubernetes' readiness probe, feeding Service Sync) is configured to use.
