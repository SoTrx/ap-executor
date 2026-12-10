## Features
- Data inputs: an `input` edge without a mapping passes its whole source node (a `RelationalDatabase`, for instance) to the operator input whose `type` is one of the node's labels. A node no input is typed for is not sent; two nodes for one input fail the operator at once. See `docs/docs/operators.md#data-inputs`.

## Breaking
- Dataset binding is removed: the `datasets` field of an execution request, the manifest's `dataset:` on inputs, and the `MOMA_MANAGEMENT_URL`, `DATASET_DB_USERNAME`, `DATASET_DB_PASSWORD` settings. Old requests and manifests still parse; the fields are ignored. Operators that read a database now take its node and hold their own read-only credentials.
