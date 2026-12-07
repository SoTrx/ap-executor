"""Fill an operator's dataset-bound inputs from the dataset the AP runs against."""
from typing import Any, Dict, List

from ap_executor.services.operator_resolver.manifest import OperatorManifest

from .catalog import DatabaseConnection, DatasetCatalog, DatasetError
from .formats import FORMATS


def requires_dataset(manifest: OperatorManifest) -> bool:
    """Whether any of the operator's inputs asks for a dataset binding."""
    return any(spec.dataset for spec in manifest.inputs)


async def bind_datasets(
    inputs: Dict[str, Any],
    manifest: OperatorManifest,
    dataset_ids: List[str],
    catalog: DatasetCatalog,
) -> Dict[str, Any]:
    """Return a copy of ``inputs`` with every dataset-bound input filled in.

    The binding wins over a value the caller sent: the connection comes from
    the dataset, not from the plan. Other keys of an object input are kept, so
    ``parameters.db_info`` is replaced and the rest of ``parameters`` is not.
    """
    connection = await _single_connection(dataset_ids, catalog)
    bound = dict(inputs)
    for spec in manifest.inputs:
        if spec.dataset is None:
            continue
        render = FORMATS.get(spec.dataset.format)
        if render is None:
            raise DatasetError(
                f"input '{spec.name}' asks for unknown dataset format "
                f"'{spec.dataset.format}' (known: {', '.join(FORMATS)})")
        value = render(connection)
        if spec.dataset.key is None:
            bound[spec.name] = value
        else:
            current = bound.get(spec.name)
            bound[spec.name] = {
                **(current if isinstance(current, dict) else {}),
                spec.dataset.key: value,
            }
    return bound


async def _single_connection(
    dataset_ids: List[str], catalog: DatasetCatalog
) -> DatabaseConnection:
    """The one database among the run's datasets.

    Datasets without a database (files, for instance) are skipped. Binding one
    operator to several databases would need the AP to say which one goes
    where, which it cannot yet, so that is an error rather than a guess.
    """
    connections = [c for c in [await catalog.connection(d) for d in dataset_ids] if c]
    if not connections:
        raise DatasetError(
            f"none of the datasets {dataset_ids} has a database connection")
    if len(connections) > 1:
        raise DatasetError(
            "several datasets have a database connection "
            f"({', '.join(c.dataset_id for c in connections)}); "
            "choosing one per operator is not supported yet")
    return connections[0]
