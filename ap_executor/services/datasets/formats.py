"""How each operator wants a database connection written into its input.

A manifest picks one by name (``dataset.format``). To support a new operator,
add a function here and register it in ``FORMATS``.
"""
from typing import Any, Callable, Dict

from .catalog import DatabaseConnection


def db_info(conn: DatabaseConnection) -> Dict[str, Any]:
    """in-dataset-discovery's ``parameters.db_info`` (``/text2sql``)."""
    return {
        "db_host": conn.host,
        "db_port": conn.port or 5432,
        "db_database": conn.database,
        "db_schema": conn.schema_name,
        "db_username": conn.username,
        "db_pass": conn.password,
    }


FORMATS: Dict[str, Callable[[DatabaseConnection], Any]] = {
    "db_info": db_info,
}
