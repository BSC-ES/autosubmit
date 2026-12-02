# Copyright 2015-2026 Earth Sciences Department, BSC-CNS
#
# This file is part of Autosubmit.
#
# Autosubmit is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# Autosubmit is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with Autosubmit.  If not, see <http://www.gnu.org/licenses/>.

"""Database helpers shared across the SQLAlchemy managers.

The most important one is column-aware batching. A single statement can only bind
a limited number of parameters (SQLite builds vary between 999 and 32766, while
PostgreSQL allows 65535). The batch size must account for the number of columns,
not only the number of rows, otherwise a bulk operation on wide rows can exceed
the limit.

You can also find upsert primitives that work both with the schemas Autosubmit
creates and the legacy databases deployed in the hubs, which lack constraints
that ``INSERT ... ON CONFLICT`` requires.
"""

from collections.abc import Iterable, Iterator, Mapping, Sequence
from typing import Any, TypeVar

from sqlalchemy import Connection, Table, delete, insert
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert

__all__ = [
    "batch_size_for",
    "chunked",
    "execute_replace",
    "execute_upsert",
    "max_params",
    "upsert_or_replace",
]

T = TypeVar("T")

KeyColumns = Sequence[str]
"""Names of the columns that identify a row."""

SQLITE_MAX_PARAMS = 999
"""Conservative floor: SQLite builds vary (999 / 32766).

SQLite 3.32.0 (2020) raised the default limit to 32766, but older builds still
cap it at 999, so the conservative value is kept.
"""

POSTGRES_MAX_PARAMS = 65535
"""PostgreSQL protocol limit for bound parameters per statement."""


def max_params(dialect_name: str) -> int:
    """Return the maximum number of bound parameters for a dialect.

    :param dialect_name: The SQLAlchemy dialect name (e.g. ``sqlite``).
    :return: The maximum number of bound parameters per statement.
    """
    if dialect_name.startswith("postgres"):
        return POSTGRES_MAX_PARAMS
    return SQLITE_MAX_PARAMS


def batch_size_for(num_columns: int, dialect_name: str) -> int:
    """Return how many rows fit in a single statement for the given width.

    :param num_columns: Number of bound parameters per row.
    :param dialect_name: The SQLAlchemy dialect name.
    :return: Number of rows per batch (at least 1).
    :raises ValueError: If ``num_columns`` is less than 1 or greater than the
        dialect parameter limit, since a single row would not fit.
    """
    limit = max_params(dialect_name)
    if num_columns < 1:
        raise ValueError(f"num_columns must be at least 1, got {num_columns}")
    if num_columns > limit:
        raise ValueError(
            f"A single row needs {num_columns} parameters but {dialect_name} allows at most {limit}"
        )
    return limit // num_columns


def chunked(items: Iterable[T], size: int) -> Iterator[list[T]]:
    """Yield ``items`` in lists of at most ``size`` elements.

    :param items: The items to split.
    :param size: The maximum size of each chunk.
    :return: An iterator over the chunks.
    """
    batch: list[T] = []
    for item in items:
        batch.append(item)
        if len(batch) == size:
            yield batch
            batch = []
    if batch:
        yield batch


def _validate_values(table: Table, values: Mapping[str, Any]) -> None:
    """Make sure every value is stored in a column of ``table``.

    The names are validated here so a typo or a column from another table
    fails fast with a clear message.

    :param table: The target table.
    :param values: The row values to insert or update.
    :raises ValueError: If a key is not a string or not a column of ``table``.
    """
    non_strings = [key for key in values if not isinstance(key, str)]
    if non_strings:
        raise ValueError(f"values keys must be strings, got {non_strings}")
    unknown_columns = [name for name in values if name not in table.c]
    if unknown_columns:
        raise ValueError(f"table {table.name} has no columns {unknown_columns}")


def _key_names(
    table: Table, values: Mapping[str, Any], key_columns: KeyColumns
) -> list[str]:
    """Validate the key columns against the table.

    :param table: The SQLAlchemy table object.
    :param values: The row values to insert or update.
    :param key_columns: The names of the columns that identify the row.
    :return: A list of the key column names.
    :raises ValueError: If ``key_columns`` is a string, empty, contains a
        non-string or a repeated name, a name is not a column of ``table``, or
        ``values`` does not contain all the key columns.
    """
    if isinstance(key_columns, str):
        raise ValueError(
            "key_columns must be a sequence, not a single string"
        )
    if not key_columns:
        raise ValueError("key_columns must contain at least one column name")
    non_strings = [key for key in key_columns if not isinstance(key, str)]
    if non_strings:
        raise ValueError(f"key_columns must be strings, got {non_strings}")
    repeated: list[str] = []
    seen: set[str] = set()
    for name in key_columns:
        if name in seen and name not in repeated:
            repeated.append(name)
        seen.add(name)
    if repeated:
        raise ValueError(f"key_columns contains repeated names: {repeated}")
    unknown_columns = [name for name in key_columns if name not in table.c]
    if unknown_columns:
        raise ValueError(f"table {table.name} has no columns {unknown_columns}")
    missing_keys = [name for name in key_columns if name not in values]
    if missing_keys:
        raise ValueError(f"values is missing key columns: {missing_keys}")
    return list(key_columns)


def execute_upsert(
    conn: Connection,
    table: Table,
    values: Mapping[str, Any],
    key_columns: KeyColumns,
) -> int:
    """Run an ``INSERT ... ON CONFLICT DO UPDATE`` statement on the given table.

    This requires ``key_columns`` to be a unique index or primary key of the table.
    Otherwise, both SQLite and PostgreSQL will raise an error.

    The statement is executed on the given connection but not committed, so the caller
    keeps control of the transaction.

    :param conn: An open SQLAlchemy connection to use.
    :param table: The SQLAlchemy table object to insert into.
    :param values: The row values (column name to value mapping) to insert.
    :param key_columns: The columns that identify the row.
    :return: The row count reported: 1 for an insert or an update, and 0 when 
        only the key columns were given and the row already existed.
    :raises ValueError: If ``values`` or ``key_columns`` are invalid for ``table``,
        or the dialect does not support upsert.
    """
    _validate_values(table, values)
    key_names = _key_names(table, values, key_columns)
    set_ = {name: value for name, value in values.items() if name not in key_names}
    dialect = conn.dialect.name
    insert_fn: Any
    if dialect.startswith("postgres"):
        insert_fn = pg_insert
    elif dialect.startswith("sqlite"):
        insert_fn = sqlite_insert
    else:
        raise ValueError(f"Upsert is not implemented for dialect {dialect}")

    statement = insert_fn(table).values(**values)
    if set_:
        statement = statement.on_conflict_do_update(
            index_elements=key_names, set_=set_
        )
    else:
        statement = statement.on_conflict_do_nothing(index_elements=key_names)
    return conn.execute(statement).rowcount


def execute_replace(
    conn: Connection,
    table: Table,
    values: Mapping[str, Any],
    key_columns: KeyColumns,
) -> int:
    """Run a ``DELETE`` + ``INSERT`` statement on the given table.

    This is a fallback for tables without a unique constraint on the key columns.
    It deletes any existing row with the same key columns, then inserts the new row.
    Duplicate rows already present are collapsed into the single insert.

    The statement is executed but not committed. A failing ``INSERT`` will roll
    back the ``DELETE``, so the previous row is never lost.

    :param conn: An open SQLAlchemy connection to use.
    :param table: The SQLAlchemy table object to insert into.
    :param values: The row values (column name to value mapping) to insert.
    :param key_columns: The columns that identify the row.
    :return: The row count reported by the ``INSERT`` statement, 1 on success.
    :raises ValueError: If ``values`` or ``key_columns`` are invalid for ``table``.
    """
    _validate_values(table, values)
    key_names = _key_names(table, values, key_columns)
    conn.execute(
        delete(table).where(*(table.c[name] == values[name] for name in key_names))
    )
    return conn.execute(insert(table).values(**values)).rowcount


def upsert_or_replace(
    conn: Connection,
    table: Table,
    values: Mapping[str, Any],
    key_columns: KeyColumns,
) -> int:
    """Run an upsert or replace statement on the given table.

    It picks the safest primitive for the actual backend:
    - PostgreSQL: tables are created following the SQLAlchemy conventions,
      so they have primary keys and unique indexes. The upsert statement is used.
    - SQLite: legacy tables in the hubs have no primary key nor unique index,
      so the replace statement is used.

    Use ``execute_upsert`` or ``execute_replace`` directly if you know the table structure
    and it is the same across backends.

    The statement is executed on the given connection but not committed, so the caller
    keeps control of the transaction.

    :param conn: An open SQLAlchemy connection to use.
    :param table: The SQLAlchemy table object to insert into.
    :param values: The row values (column name to value mapping) to insert.
    :param key_columns: The columns that identify the row.
    :return: The row count reported by the driver.
    :raises ValueError: If ``values`` or ``key_columns`` are invalid for ``table``.
    """
    dialect = conn.dialect.name
    if dialect.startswith("postgres"):
        return execute_upsert(conn, table, values, key_columns)
    return execute_replace(conn, table, values, key_columns)
