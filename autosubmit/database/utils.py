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
from sqlalchemy.sql.elements import ColumnElement

__all__ = [
    "batch_size_for",
    "chunked",
    "execute_replace",
    "execute_upsert",
    "max_params",
    "upsert_or_replace",
]

T = TypeVar("T")

IndexElements = Sequence[str | ColumnElement[Any]]
"""Columns to identify a row in a table. Could be names or SQLAlchemy column objects."""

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


def _key_names(values: Mapping[str, Any], index_elements: IndexElements) -> list[str]:
    """Return the key column names and make sure ``values`` contains them all.
    
    :param values: The row values to insert or update.
    :param index_elements: The columns that identify the row.
    :return: The key column names.
    :raises ValueError: If ``values`` does not contain the key columns.
    """
    key_names = [
        element if isinstance(element, str) else element.name
        for element in index_elements
    ]
    if not key_names:
        raise ValueError("index_elements must contain at least one column")
    missing_keys = [name for name in key_names if name not in values]
    if missing_keys:
        raise ValueError(f"values is missing key columns: {missing_keys}")
    return key_names


def execute_upsert(
        conn: Connection,
        table: Table,
        values: Mapping[str, Any],
        index_elements: IndexElements,
) -> int:
    """Run an ``INSERT ... ON CONFLICT DO UPDATE`` statement on the given table.
    
    This requires ``index_elements`` to be a unique index or primary key of the table.
    Otherwise, both SQLite and PostgreSQL will raise an error.
    
    The statement is executed on the given connection but not committed, so the caller
    keeps control of the transaction.
    
    :param conn: An open SQLAlchemy connection to use.
    :param table: The SQLAlchemy table object to insert into.
    :param values: The row values (column name to value mapping) to insert.
    :param index_elements: The columns that identify the row.
    :return The row count.
    :raises ValueError: If ``values`` does not contain the key columns, or the dialect does not support upsert.
    """
    key_names = _key_names(values, index_elements)
    set_ = {name: value for name, value in values.items() if name not in key_names}
    dialect = conn.dialect.name
    insert_fn: Any
    if dialect.startswith("postgres"):
        insert_fn = pg_insert
    elif dialect.startswith("sqlite"):
        insert_fn = sqlite_insert
    else:
        raise ValueError(f"Upsert is not implemented for dialect {dialect}")

    statement = (
        insert_fn(table)
        .values(**values)
        .on_conflict_do_update(
            index_elements=list(index_elements),
            set_=set_
        )
    )
    return conn.execute(statement).rowcount


def execute_replace(
        conn: Connection,
        table: Table,
        values: Mapping[str, Any],
        index_elements: IndexElements,
) -> int:
    """Run a ``DELETE`` + ``INSERT`` statement on the given table.

    This is a fallback for dialects that do not support upsert. It deletes any existing
    row with the same key columns, then inserts the new row. The statement is executed
    on the given connection but not committed, so the caller keeps control of the transaction.

    :param conn: An open SQLAlchemy connection to use.
    :param table: The SQLAlchemy table object to insert into.
    :param values: The row values (column name to value mapping) to insert.
    :param index_elements: The columns that identify the row.
    :return The row count reported by the ``INSERT`` statement.
    :raises ValueError: If ``values`` does not contain the key columns.
    """
    key_names = _key_names(values, index_elements)
    conn.execute(
        delete(table).where(
            *(table.c[name] == values[name] for name in key_names)
        )
    )
    return conn.execute(insert(table).values(**values)).rowcount


def upsert_or_replace(
        conn: Connection,
        table: Table,
        values: Mapping[str, Any],
        index_elements: IndexElements,
) -> int:
    """Run an upsert or replace statement on the given table.

    It picks the safest primitive for the actual backend:
    - PostgreSQL: tables are created following the SQLAlchemy conventions,
      so they have primary keys and unique indexes. The upsert statement is used.
    - SQLite: legacy tables in the hubs have no primary key nor unique index,
      so the replace statement is used.
    
    Use ``execute_upsert`` or ``execute_replace`` directly if you know the table structure
    and its the same across backends.

    The statement is executed on the given connection but not committed, so the caller
    keeps control of the transaction.

    :param conn: An open SQLAlchemy connection to use.
    :param table: The SQLAlchemy table object to insert into.
    :param values: The row values (column name to value mapping) to insert.
    :param index_elements: The columns that identify the row.
    :return The row count reported.
    :raises ValueError: If ``values`` does not contain the key columns.
    """
    dialect = conn.dialect.name
    if dialect.startswith("postgres"):
        return execute_upsert(conn, table, values, index_elements)
    return execute_replace(conn, table, values, index_elements)
