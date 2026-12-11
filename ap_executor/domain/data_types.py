"""Which dataset node an operator input of a data type accepts."""
from typing import Iterable

# moma's parent data types, which no node carries as a label: a node has its own
# type and Data (["CsvSet", "Data"]), never StructuredData. They are the types that
# extend structuredData/unstructuredData in moma-management's schema
# (domain/schema/nodes/dataset/). Keep in sync with ap-management's
# internal/data_types.py and moma-at-home-ui's src/graph.ts.
SUBTYPES = {
    "StructuredData": frozenset({"RelationalDatabase", "CsvSet", "JSONSet", "XMLSet"}),
    "UnstructuredData": frozenset({"TextSet", "PDFSet", "ImageSet", "VideoSet"}),
}


def accepts(input_type: str, labels: Iterable[str]) -> bool:
    """True when a node with these labels is of the input's type or one of its subtypes."""
    labels = set(labels)
    return input_type in labels or not SUBTYPES.get(input_type, frozenset()).isdisjoint(labels)
