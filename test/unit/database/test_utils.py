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

"""Unit tests for ``autosubmit.database.utils``."""

import re
from collections.abc import Callable, Iterator
from typing import Any
from unittest.mock import MagicMock

import pytest
from sqlalchemy import (
    Column,
    Engine,
    Integer,
    MetaData,
    String,
    Table,
    create_engine,
    insert,
    select,
)
from sqlalchemy.dialects import postgresql
from sqlalchemy.exc import IntegrityError

from autosubmit.database.utils import (
    batch_size_for,
    chunked,
    execute_replace,
    execute_upsert,
    max_params,
    upsert_or_replace,
)

METADATA = MetaData()

KEYED_TABLE = Table(
    "keyed",
    METADATA,
    Column("id", Integer, primary_key=True),
    Column("name", String, nullable=False),
    Column("value", String, nullable=False),
)
"""Generic table with a primary key for testing upsert and replace operations."""

UNKEYED_TABLE = Table(
    "unkeyed",
    METADATA,
    Column("id", Integer, nullable=False),
    Column("name", String, nullable=False),
    Column("value", String, nullable=False),
)
"""Legacy table without primary key nor unique constraints."""


@pytest.fixture
def sqlite_engine() -> Iterator[Engine]:
    """An in-memory SQLite engine with the test tables created."""
    engine = create_engine("sqlite://")
    METADATA.create_all(engine)
    try:
        yield engine
    finally:
        engine.dispose()


@pytest.mark.parametrize(
    "dialect,expected",
    [
        ("sqlite", 999),
        ("postgresql", 65535),
    ],
)
def test_max_params(dialect: str, expected: int) -> None:
    """Return the conservative parameter limit for each backend."""
    assert max_params(dialect) == expected


@pytest.mark.parametrize(
    "num_columns,dialect,expected",
    [
        (1, "sqlite", 999),
        (4, "sqlite", 249),
        (36, "sqlite", 27),
        (1, "postgresql", 65535),
        (36, "postgresql", 1820),
    ],
)
def test_batch_size_for_accounts_for_columns(
    num_columns: int, dialect: str, expected: int
) -> None:
    """The batch size shrinks as rows get wider."""
    assert batch_size_for(num_columns, dialect) == expected


@pytest.mark.parametrize(
    "num_columns,dialect",
    [
        (0, "sqlite"),
        (-1, "sqlite"),
        (1000, "sqlite"),
        (65536, "postgresql"),
    ],
)
def test_batch_size_for_rejects_invalid_columns(num_columns: int, dialect: str) -> None:
    """A non-positive width or one wider than the dialect limit is a caller error."""
    with pytest.raises(ValueError):
        batch_size_for(num_columns, dialect)


@pytest.mark.parametrize("size", [1, 2, 3, 10])
def test_chunked_keeps_order_and_size(size: int) -> None:
    """Chunking preserves order and never exceeds the requested size."""
    items = list(range(7))

    chunks = list(chunked(items, size))

    assert all(len(chunk) <= size for chunk in chunks)
    assert [item for chunk in chunks for item in chunk] == items


def test_chunked_empty() -> None:
    """Chunking an empty iterable yields nothing."""
    assert list(chunked([], 3)) == []


def test_execute_upsert_rejects_unsupported_dialects() -> None:
    """Only dialects with upsert implementations are supported."""
    conn = MagicMock()
    conn.dialect.name = "random-dialect"

    conn.execute.assert_not_called()
    with pytest.raises(ValueError, match="not implemented for dialect random-dialect"):
        execute_upsert(conn, KEYED_TABLE, {"id": 1, "name": "a", "value": "b"}, ["id"])


def test_execute_replace_rolls_back_delete_on_error(sqlite_engine) -> None:
    """If the delete succeeds but the insert fails, the delete is rolled back."""
    with sqlite_engine.begin() as conn:
        execute_replace(conn, UNKEYED_TABLE, {"id": 1, "name": "a", "value": "kept"}, ["id"])

    with pytest.raises(IntegrityError):
        with sqlite_engine.begin() as conn:
            execute_replace(conn, UNKEYED_TABLE, {"id": 1, "name": None, "value": "new"}, ["id"])

    with sqlite_engine.connect() as conn:
        rows = conn.execute(select(UNKEYED_TABLE)).all()

    assert [(row.id, row.name, row.value) for row in rows] == [(1, "a", "kept")]


def test_execute_replace_collapses_duplicates(sqlite_engine) -> None:
    """Rows duplicated are collapsed into a single row, winning the oldest one."""
    with sqlite_engine.begin() as conn:
        conn.execute(
            insert(UNKEYED_TABLE),
            [
                {"id": 1, "name": "a", "value": "old-1"},
                {"id": 1, "name": "a", "value": "old-2"},
            ],
        )
        execute_replace(conn, UNKEYED_TABLE, {"id": 1, "name": "a", "value": "new"}, ["id"])

    with sqlite_engine.connect() as conn:
        rows = conn.execute(select(UNKEYED_TABLE)).all()

    assert [(row.id, row.name, row.value) for row in rows] == [(1, "a", "new")]


@pytest.mark.parametrize(
    "func", [execute_upsert, execute_replace], ids=["upsert", "replace"]
)
@pytest.mark.parametrize(
    "values,key_columns,match",
    [
        pytest.param(
            {"id": 1, "name": "a", "value": "b"},
            [],
            "at least one column name",
            id="empty key columns",
        ),
        pytest.param(
            {"name": "a", "value": "b"},
            ["id"],
            "values is missing key columns",
            id="missing key column in values",
        ),
        pytest.param(
            {"id": 1, "name": "a", "value": "b", "other_id": 1},
            ["other_id"],
            re.escape("table keyed has no columns ['other_id']"),
            id="key column of another table",
        ),
        pytest.param(
            {"idd": 1, "name": "a", "value": "b"},
            ["idd"],
            re.escape("table keyed has no columns ['idd']"),
            id="unknown key column",
        ),
        pytest.param(
            {"id": 1, "name": "a", "value": "b"},
            [1],
            r"key_columns must be strings, got \[1\]",
            id="non-string key column",
        ),
        pytest.param(
            {"id": 1, "name": "a", "value": "b"},
            ["id", "id"],
            r"key_columns contains repeated names: \['id'\]",
            id="repeated key column",
        ),
        pytest.param(
            {"id": 1, "name": "a", "value": "b"},
            "id",
            r"key_columns must be a list of column names, not a single string",
            id="single key column",
        ),
        pytest.param(
            {},
            ["id"],
            re.escape("values is missing key columns: ['id']"),
            id="empty values",
        ),
        pytest.param(
            {"id": 1, "name": "a", "valu": "b"},
            ["id"],
            re.escape("table keyed has no columns ['valu']"),
            id="unknown value column",
        ),
        pytest.param(
            {1: "a", "name": "a", "value": "b"},
            [1],
            r"values keys must be strings, got \[1\]",
            id="non-string values key",
        ),
    ],
)
def test_upsert_and_replace_reject_invalid_arguments(
    func: Callable[..., int],
    values: dict[Any, Any],
    key_columns: list[Any],
    match: str,
) -> None:
    """Invalid values or key columns fail before executing any statement."""
    conn = MagicMock()

    with pytest.raises(ValueError, match=match):
        func(conn, KEYED_TABLE, values, key_columns)

    conn.execute.assert_not_called()


def test_upsert_or_replace_uses_upsert_for_postgres() -> None:
    """PostgreSQL tables are created with a primary key or unique index, so upsert is used."""
    conn = MagicMock()
    conn.dialect.name = "postgresql"
    conn.execute.return_value.rowcount = 1


    rowcount = upsert_or_replace(conn, KEYED_TABLE, {"id": 1, "name": "a", "value": "b"}, ["id"])

    assert rowcount == 1
    conn.execute.assert_called_once()
    statement = conn.execute.call_args.args[0]
    sql = str(statement.compile(dialect=postgresql.dialect()))
    assert "ON CONFLICT (id) DO UPDATE SET name" in sql


def test_upsert_or_replace_uses_replace_on_sqlite(sqlite_engine) -> None:
    """SQLite tables are created without a primary key or unique index, delete + insert is used."""
    with sqlite_engine.begin() as conn:
        upsert_or_replace(conn, UNKEYED_TABLE, {"id": 1, "name": "a", "value": "old"}, ["id"])
        upsert_or_replace(conn, UNKEYED_TABLE, {"id": 1, "name": "a", "value": "new"}, ["id"])

    with sqlite_engine.connect() as conn:
        rows = conn.execute(select(UNKEYED_TABLE)).all()

    assert len(rows) == 1
    assert rows[0].id == 1
    assert rows[0].name == "a"
    assert rows[0].value == "new"
