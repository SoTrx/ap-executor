"""Dataset binding: give operators the connection to the data the AP runs on.

A planned AP is compatible with a dataset but does not contain it. The caller
names the datasets in the execution request (``ApInstance.datasets``), and an
operator manifest marks which input takes the connection (``dataset:`` on an
input, see ``DatasetBinding``). Before calling that operator, the executor
looks the dataset up in moma-management and writes its connection in.

- ``catalog.py``: reads a dataset's database connection from moma.
- ``formats.py``: renders it in the shape an operator expects.
- ``binding.py``: puts the rendered value into the operator's inputs.
"""
from .binding import bind_datasets, requires_dataset
from .catalog import DatabaseConnection, DatasetCatalog, DatasetError, MomaDatasetCatalog

__all__ = [
    "DatabaseConnection",
    "DatasetCatalog",
    "DatasetError",
    "MomaDatasetCatalog",
    "bind_datasets",
    "requires_dataset",
]
