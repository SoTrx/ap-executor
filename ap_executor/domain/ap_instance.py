import re
from collections.abc import Iterator
from typing import Any, Dict, List, Tuple

from moma_management.domain.analytical_pattern import AnalyticalPattern
from moma_management.domain.generated.edges.edge_schema import EdgeLabel
from moma_management.domain.generated.nodes.node_schema import Node
from pydantic import BaseModel, field_validator, model_validator

# One segment of a mapping expression: a bracketed dict key ``['name']`` or a
# list index ``[0]``. Used by ``_parse_path`` to turn a mapping expression into
# a real path; ``_last_key`` keeps its own single-key regex for the flat source
# side.
_SEG_RE = re.compile(r"\['([^']+)'\]|\[(\d+)\]")

# The keys ``resolve_operator_input_values`` injects into every operator's
# resolved inputs: the AP's own graph, under the two names MoMaGraphModel uses
# on the wire. They are *offered*, not requested -- an operator only ever sees
# them by declaring them in its manifest. ``_filter_inputs``
# (workflows/operator_execution.py) reads this back so that an operator opting
# into ``additional_inputs`` gets its undeclared *data* inputs without also
# being handed the whole graph it never asked for.
AP_GRAPH_INPUT_KEYS = frozenset({"nodes", "edges"})


def _unwrap_inputs(values: Any) -> Any:
    """``{"inputs": {...}}`` becomes ``{...}``; anything else is left as is."""
    if (isinstance(values, dict) and list(values) == ["inputs"]
            and isinstance(values["inputs"], dict)):
        return values["inputs"]
    return values


class ApInstance(BaseModel):
    """An AP *instance*: an AP template plus the runtime values to execute it with.

    ``state`` is namespaced by operator node id, mapping each operator's input
    name to its caller-supplied value (or, once executed, its output):
    ``{node_id: {name: value}}``. ap-management's ``/plan`` writes the same
    thing as ``{node_id: {"inputs": {name: value}}}``; that shape is accepted
    too, so a plan can be executed as it comes.
    """
    ap: AnalyticalPattern
    state: Dict[str, Dict[str, Any]] = {}

    @field_validator("state", mode="before")
    @classmethod
    def _accept_plan_state(cls, state: Any) -> Any:
        """Unwrap ``/plan``'s ``{node_id: {"inputs": {...}}}`` into ``{node_id: {...}}``."""
        if not isinstance(state, dict):
            return state
        return {node_id: _unwrap_inputs(values) for node_id, values in state.items()}

    @model_validator(mode="after")
    def _operators_can_be_ordered(self) -> "ApInstance":
        """Reject an AP whose ``follows`` edges loop, before anything is scheduled."""
        for _ in self.iter_operators():
            pass
        return self

    def model_dump(self, **kwargs):
        """Serialize by alias by default.

        dapr-ext-workflow's automatic workflow-input serialization dumps by
        field name but reconstructs by alias only (no ``populate_by_name``).
        That breaks for any nested ``moma_management`` model whose alias
        differs from its field name --- e.g. ``Edge.from_`` (aliased to
        ``"from"``, since ``from`` is a Python keyword). Default to
        ``by_alias=True`` so the round trip through Dapr matches.
        """
        kwargs.setdefault("by_alias", True)
        return super().model_dump(**kwargs)

    def iter_operators(self) -> Iterator[Node]:
        """Return operator nodes in topological (dependency) order.

        Operators connected via ``follows`` edges are ordered such that
        predecessors are executed first. Operators without ordering constraints
        are appended in node-list order.

        Raises:
            ValueError: if ``follows`` edges form a loop. Kahn's algorithm never
                reaches the operators in it, which would otherwise be skipped
                silently and leave a run that "succeeds" without running them.
        """
        OPERATOR_LABELS = {"Operator"}
        operator_nodes = [
            n for n in self.ap.nodes
            if OPERATOR_LABELS & set(n.labels)
        ]

        # Build adjacency from "follows" edges (from_ follows to_ => to_ first)
        id_to_node = {n.id: n for n in operator_nodes}
        in_degree: dict = {n.id: 0 for n in operator_nodes}
        adj: dict = {n.id: [] for n in operator_nodes}

        for edge in self.ap.edges or []:
            if EdgeLabel.follows in edge.labels:
                # edge.from_ follows edge.to  →  edge.to must come before edge.from_
                if edge.to in id_to_node and edge.from_ in id_to_node:
                    adj[edge.to].append(edge.from_)
                    in_degree[edge.from_] += 1

        # Kahn's algorithm (operator with the least dependency is executed first)
        queue = [nid for nid, deg in in_degree.items() if deg == 0]
        ordered = 0

        while queue:
            nid = queue.pop(0)
            ordered += 1
            yield id_to_node[nid]

            for neighbour in adj[nid]:
                in_degree[neighbour] -= 1
                if in_degree[neighbour] == 0:
                    queue.append(neighbour)

        if ordered < len(operator_nodes):
            looping = [(n.properties or {}).get("name", str(n.id))
                       for n in operator_nodes if in_degree[n.id] > 0]
            raise ValueError(f"operators {looping} cannot be ordered: a loop in the 'follows' edges blocks them")

    def resolve_operator_input_values(self, operator_id: str) -> Dict[str, Any]:
        """
        Resolve the input values of an operator given the current state of the ap instance

        Args:
            operator_id: The id of the operator whose inputs are being resolved

        Upstream-mapped values overlay (override) any same-named caller parameter.
        """
        # Every operator is *offered* the AP it belongs to, under the two names
        # MoMaGraphModel uses on the wire. Operators whose manifest does not
        # declare ``nodes``/``edges`` never see them --- ``_filter_inputs`` drops
        # undeclared keys --- so this is invisible to every existing operator.
        # Operators that DO declare them (ap-explanation, whose request body is a
        # whole AP graph) get a body that is a valid AP without any translation
        # layer.
        #
        # ``by_alias`` is load-bearing: ``Edge.from_`` is aliased to ``"from"``
        # (a Python keyword), and an operator parsing this with moma_management's
        # own models would reject ``"from_"``. ``mode="json"`` renders the UUID
        # and enum values as the plain strings the wire needs (httpx ``json=``,
        # the Dapr activity-input round trip).
        #
        # Dumping per call also hands each operator its own copy, so the nested
        # writes below cannot leak from one operator's inputs into another's, nor
        # mutate ``self.ap``.
        resolved: Dict[str, Any] = {
            "nodes": [n.model_dump(mode="json", by_alias=True) for n in self.ap.nodes],
            "edges": [e.model_dump(mode="json", by_alias=True) for e in (self.ap.edges or [])],
        }
        resolved.update(self.state.get(operator_id, {}))
        output_index = self._output_index()

        for edge in self.ap.edges or []:
            if EdgeLabel.input not in edge.labels or str(edge.to) != operator_id:
                continue

            edge_mapping = (
                edge.properties.mapping if edge.properties else None) or {}
            for target_expr, source_expr in edge_mapping.items():
                target_path = self._parse_path(target_expr)
                source_field = self._last_key(source_expr)  # unchanged - outputs are flat
                # Trace through a ResultType hop if present; otherwise the input
                # edge points straight at the producing operator.
                producer_id, output_name = output_index.get(
                    (str(edge.from_), source_field), (str(edge.from_), source_field)
                )
                producer_result = self.state.get(producer_id)
                if producer_result is not None and output_name in producer_result:
                    self._write_path(
                        resolved, target_path, producer_result[output_name])

        return resolved

    def data_nodes(self, operator_id: str) -> List[Dict[str, Any]]:
        """The nodes an ``input`` edge without a mapping feeds to this operator.

        Such an edge passes its whole source node, a dataset for instance
        (``RelationalDatabase -input-> Text to SQL``). Which input receives it
        depends on the input types the operator declares, so the operator
        activity, which has the manifest, picks it (``_bind_data_nodes``).
        """
        by_id = {str(n.id): n for n in self.ap.nodes}
        return [
            by_id[str(edge.from_)].model_dump(mode="json", by_alias=True)
            for edge in self.ap.edges or []
            if EdgeLabel.input in edge.labels and str(edge.to) == operator_id
            and not (edge.properties and edge.properties.mapping)
            and str(edge.from_) in by_id
        ]

    def _output_index(self) -> Dict[Tuple[str, str], Tuple[str, str]]:
        """Map every ``output`` edge to ``(target_node, field) -> (producer_op, output_name)``.

        Lets an ``input`` edge that reads a ``ResultType`` field trace back to the
        operator (and output name) that actually produced the value.
        """
        index: Dict[Tuple[str, str], Tuple[str, str]] = {}
        for edge in self.ap.edges or []:
            if EdgeLabel.output not in edge.labels:
                continue
            edge_mapping = (
                edge.properties.mapping if edge.properties else None) or {}
            for target_expr, source_expr in edge_mapping.items():
                index[(str(edge.to), self._last_key(target_expr))] = (
                    str(edge.from_),
                    self._last_key(source_expr),
                )
        return index

    def _last_key(self, expr: str) -> str:
        """Return the last bracketed identifier of a mapping expression.

        ``to['inputs']['sql']`` -> ``sql``; ``from['outputs']['query']`` -> ``query``.
        Falls back to the raw expression if it isn't bracketed.

        Still used for the *source* side of a mapping and for ``_output_index``:
        an operator's output is always a flat dict, so the last key is the whole
        path there. The *target* side goes through ``_parse_path`` instead.
        """
        KEY_RE = re.compile(r"\['([^']+)'\]")
        keys = KEY_RE.findall(expr)
        return keys[-1] if keys else expr

    def _parse_path(self, expr: str) -> "list[str | int]":
        """Parse a mapping expression into a path of dict keys and list indices.

        ``to['inputs']['sql']``                          -> ['sql']
        ``to['inputs']['nodes'][1]['properties']['q']``  -> ['nodes', 1, 'properties', 'q']

        The leading ``inputs`` segment is a marker naming the side of the
        mapping, not a real container --- the dict being written to *is* the
        inputs --- so it is dropped. Everything after it is a path into the
        resolved input values.
        """
        segments: "list[str | int]" = [
            key if key else int(idx) for key, idx in _SEG_RE.findall(expr)
        ]
        if segments and segments[0] == "inputs":
            segments = segments[1:]
        return segments or [expr]

    def _write_path(self, target: Dict[str, Any], path: "list[str | int]", value: Any) -> None:
        """Write ``value`` into ``target`` at ``path``, which must already exist.

        Deliberately does not create missing containers: a mapping into a path
        the AP does not have is a malformed AP, and failing here names the
        expression, while silently creating ``{'nodes': {'1': ...}}`` would
        surface much later as an operator rejecting a body for no visible reason.
        """
        cursor: Any = target
        for segment in path[:-1]:
            try:
                cursor = cursor[segment]
            except (KeyError, IndexError, TypeError) as exc:
                raise ValueError(
                    f"mapping target path {path!r} does not exist in the resolved inputs"
                ) from exc
        cursor[path[-1]] = value
