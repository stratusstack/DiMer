"""Table names as users type them: splitting, and looking up the table's metadata.

The single parser for SQL sources, shared by the diff algorithms, the CLI's
key detection and value search.
"""

from typing import Any, NamedTuple, Optional

from dimer.core.models import TableMetadata


class TableNameError(ValueError):
    """A table name is malformed, points at an unreachable database, or doesn't exist."""


class TableName(NamedTuple):
    """The parts of ``[database.][schema.]table``; missing parts are None."""

    database: Optional[str]
    schema: Optional[str]
    table: str


def split_table_name(name: str) -> TableName:
    """Split ``table``, ``schema.table`` or ``database.schema.table``, dropping quotes."""
    parts = [p.strip().strip('"`') for p in name.split(".")]
    if len(parts) > 3 or not all(parts):
        raise TableNameError(
            f"Invalid table name {name!r}: expected table, schema.table or database.schema.table"
        )
    database, schema, table = [None] * (3 - len(parts)) + parts
    return TableName(database, schema, table)


def get_sql_table_metadata(connector: Any, name: str) -> TableMetadata:
    """Metadata for a table typed by the user on a SQL connector.

    Raises ``TableNameError`` when the name points at a database this
    connection can't look into, or when the table has no visible columns.
    """
    database, schema, table = split_table_name(name)
    if database is None:
        metadata = connector.get_table_metadata(table, schema)
    else:
        metadata = connector.get_metadata_in_database(table, schema, database)
    if not metadata.columns:
        # Catalogs hide tables the user can't read, so say who and where we looked
        cfg = connector.connection_config
        looked = [
            f"{label} {value!r}"
            for label, value in (
                ("database", database or getattr(cfg, "database", None)),
                ("user", getattr(cfg, "username", None)),
            )
            if value
        ]
        where = f" ({', '.join(looked)})" if looked else ""
        raise TableNameError(
            f"Table not found, or no permission to read it: {name}{where}"
        )
    return metadata
