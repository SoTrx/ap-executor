## Features
- Async operators get a time limit: `execution.async.max_duration_seconds` in the manifest (default 3600). A run that never reaches a final status fails with the last status it saw.
- Operator status words are case-insensitive (`SUCCESS`, `Done`, ... all count).
- An AP whose `follows` edges form a loop is rejected with a 422 before it runs.
- OpenTelemetry auto-instrumentation for the executor and the magic operator (logging, FastAPI, gRPC, httpx).

## Fix
- One error rule for every operator call: 5xx, 408 and 429 are retried; other 4xx, a non-JSON or non-object body, a missing job id, a failed status, missing inputs and `auth: bearer` without OIDC credentials fail the operator at once with a clear message, instead of being retried 3 times.
- "Operator not found" names the Consul service it looked for, and hints when only unversioned instances exist. An invalid `version` is refused.
- The sync endpoint's 504 (timeout) path works again.

## Chores
- Operator lookup flattened into `services/operator_resolver/{resolver,manifest}.py`; strategies picked from one `strategy_for(mode, protocol)` table. See `docs/docs/operators.md` for adding an operator.
- OpenTelemetry dependencies cut to the 6 packages in use.
- `.env` is no longer tracked.
- E2E stack sets `OTEL_SDK_DISABLED=true` (no collector there).
