## Features
- Execution history in MoMa: with `MOMA_MANAGEMENT_URL` set, each finished run is posted to MoMa as a `SystemEvaluation` of its AP (`POST /aps/{id}/evaluations`), with its status, start time, duration and per-operator durations and errors. Best effort: an AP MoMa does not hold is logged, never fails the run. See `docs/docs/usage.md#execution-history`.
- Durations: results carry `ap_id`, `started_at` and `duration_seconds`, and each operator its `duration_seconds`.
- Run ids (`task_id`, `workflow_instance_id`) are standard UUIDs, the `executionId` MoMa expects.
