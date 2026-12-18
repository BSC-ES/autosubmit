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

"""Base SQLAlchemy database manager shared by all Autosubmit target databases."""
from collections.abc import Iterable
from itertools import product
from typing import Any, cast

from sqlalchemy import (
    ClauseElement,
    Connection,
    Engine,
    MetaData,
    bindparam,
    delete,
    desc,
    func,
    insert,
    inspect,
    select,
    text,
)
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.schema import CreateSchema, CreateTable, DropTable

from autosubmit.config.basicconfig import BasicConfig
from autosubmit.database import session
from autosubmit.database.models.tables import GENERALTABLES, Table, TableRegistry
from autosubmit.database.schema_version import (
    ensure_schema_version_table,
    get_schema_version,
    record_schema_version,
    schema_version_table,
)
from autosubmit.database.utils import batch_size_for, chunked

_IN_VALUE_TYPES = (list, tuple, set, frozenset)


def _is_in_value(value: Any) -> bool:
    """Return whether ``value`` should be rendered as a chunked ``IN`` list.

    Scalars (including ``str``) are compared for equality. These container
    types are treated as ``IN`` collections and split into safe batches.

    :param value: Candidate filter value.
    :return: ``True`` when the value is an ``IN`` collection.
    """
    return isinstance(value, _IN_VALUE_TYPES)


def _apply_filters(
        statement: Any,
        table: "Table",
        scalar_filters: dict[str, Any],
        in_filters: dict[str, Any],
) -> tuple[Any, dict[str, Any]]:
    """Apply equality and expanding-``IN`` filters to ``statement``.

    Each ``IN`` column is bound through an expanding parameter named
    ``in_<column>`` so the same compiled statement can be reused for every
    batch.

    :param statement: Statement to add the conditions to.
    :param table: SQLAlchemy ``Table`` the statement targets.
    :param scalar_filters: Column name to scalar value, compared with equality.
    :param in_filters: Column name to an iterable of values, compared with ``IN``.
    :return: The updated statement and a mapping of ``IN`` bind name to values.
    """
    for key, value in scalar_filters.items():
        statement = statement.where(table.c[key] == value)

    in_values: dict[str, Any] = {}
    for key, value in in_filters.items():
        bind_name = f"in_{key}"
        statement = statement.where(table.c[key].in_(bindparam(bind_name, expanding=True)))
        in_values[bind_name] = value
    return statement, in_values


class SchemaVersionedManager:
    """Tracks the schema version of a single target database.

    Subclasses that own a target set ``SCHEMA_VERSION`` to the version they
    expect and give the target a unique ``SCHEMA_VERSION_TABLE_NAME``
    (targets that share a schema must not reuse the same table name).
    """

    # Schema version expected for the target database. When set, the manager
    # records it in a ``schema_version`` table inside the target database.
    SCHEMA_VERSION: int | None = None
    SCHEMA_VERSION_TABLE_NAME = "schema_version"

    def _init_schema_version(self, metadata: MetaData) -> None:
        """Build the per-target ``schema_version`` table on ``metadata``."""
        self._schema_version_table = schema_version_table(
            metadata, name=self.SCHEMA_VERSION_TABLE_NAME
        )

    def _set_schema_version(self, target: Engine | Connection, version: int | None = None) -> None:
        """Create the ``schema_version`` table and record ``version``.

        :param target: An open connection, or an engine (a transaction is opened).
        :param version: Version to record; defaults to ``SCHEMA_VERSION``.
        """
        version = self.SCHEMA_VERSION if version is None else version
        if version is None:
            return
        ensure_schema_version_table(target, self._schema_version_table)
        record_schema_version(target, self._schema_version_table, version)

    def _get_schema_version(self, target: Engine, schema: str | None = None) -> int:
        """Read the recorded schema version, or 0 if it is unknown.

        :param target: An engine to read from.
        :param schema: Optional schema name.
        :return: The recorded version, or 0 if it is unknown.
        """
        return get_schema_version(target, self._schema_version_table, schema)


class DbManager(SchemaVersionedManager):
    """A database manager using SQLAlchemy.

    It supports the SQLite and PostgreSQL backends used by Autosubmit.
    """

    def __init__(self, db_path: str, schema: str | None = None, historical: bool = False) -> None:
        self.engine = None
        self.engine_historical = None
        if BasicConfig.DATABASE_BACKEND == "sqlite":
            if historical:
                self.engine_historical = session.get_engine(db_path)
            else:
                self.engine = session.get_engine(db_path)
        else:
            # Postgres is unified
            self.engine: Engine = session.get_engine(db_path)
            self.engine_historical = self.engine

        self.schema = schema if BasicConfig.DATABASE_BACKEND != "sqlite" else None
        self.table_registry = TableRegistry(self.schema)
        self._init_schema_version(self.table_registry.metadata)
        self._schema_version_ensured = False

    def _target_engine(self) -> Engine:
        """Return the engine that owns the tables managed by this instance."""
        return cast(Engine, self.engine_historical or self.engine)

    def _ensure_schema_version(self) -> None:
        """Ensure the ``schema_version`` table exists and records the current version."""
        if self.SCHEMA_VERSION is None or self._schema_version_ensured:
            return
        engine = self._target_engine()
        with engine.begin() as conn:
            if self.schema:
                conn.execute(CreateSchema(self.schema, if_not_exists=True))
            self._set_schema_version(conn)
        self._schema_version_ensured = True

    def _get_engine(self, table_name: str | None = None) -> Engine:
        """Return the appropriate engine based on context.

        :param table_name: Optional table name; general tables are routed to the historical engine when available.
        :return: The selected SQLAlchemy engine.
        """
        if table_name and table_name in GENERALTABLES and self.engine_historical:
            return self.engine_historical
        return self.engine

    def _run_chunked(
            self,
            engine: Engine,
            statement: Any,
            values_by_col: dict[str, Iterable[Any]],
            *,
            mode: str = "rows",
            reserved: int = 0,
    ) -> list[Any] | int:
        """Run ``statement`` once per batch, keeping each execution under the limit.

        ``statement`` is built once with one expanding bound parameter per ``IN``
        column (named ``in_<column>``), so it is reused and cached across every
        batch. Values in each collection are deduplicated preserving first-seen
        order before chunking. Batches are disjoint by value, so combining them
        with union (``rows``), ``rowcount`` sum, or ``scalar`` sum is exact.

        :param engine: Engine that owns the statement's table.
        :param statement: Statement already carrying the expanding ``IN`` binds.
        :param values_by_col: Mapping of bind name to the values for that ``IN``.
        :param mode: ``rows`` concatenates the result rows, ``rowcount`` sums the
            affected rows, ``scalar`` sums the first column of each result.
        :param reserved: Number of non-``IN`` bound parameters in the statement,
            kept aside so the batch size does not exceed the dialect limit.
        :return: The combined rows (``rows``) or the summed value (other modes).
        """
        batch_size = max(1, batch_size_for(len(values_by_col), engine.dialect.name) - reserved)
        batches = (chunked(list(dict.fromkeys(values)), batch_size)
                   for values in values_by_col.values())

        rows: list[Any] = []
        total = 0
        with engine.begin() as conn:
            for combination in product(*batches):
                params = dict(zip(values_by_col, combination))
                result = conn.execute(statement, params)
                if mode == "rows":
                    rows.extend(result.fetchall())
                elif mode == "rowcount":
                    total += result.rowcount
                else:
                    total += int(result.scalar() or 0)
        return rows if mode == "rows" else total

    def create_table(self, table_name: str) -> None:
        self._ensure_schema_version()
        table = self.table_registry.get(table_name)
        with self._get_engine(table_name).begin() as conn:
            if self.schema:
                conn.execute(CreateSchema(self.schema, if_not_exists=True))
            conn.execute(CreateTable(table, if_not_exists=True))
            # Auto-add missing columns for schema evolution
            schema_arg = {"schema": self.schema} if self.schema else {}
            existing = {col['name'] for col in inspect(conn).get_columns(table_name, **schema_arg)}
            for column in table.columns:
                if column.name not in existing:
                    qualified_name = f"{self.schema}.{table_name}" if self.schema else table_name
                    conn.execute(
                        text(f"ALTER TABLE {qualified_name} ADD COLUMN {column.name} {column.type}")
                    )

    def drop_table(self, table_name: str) -> None:
        table = self.table_registry.get(table_name)
        with self._get_engine(table_name).begin() as conn:
            conn.execute(DropTable(table, if_exists=True))

    def insert(self, table_name: str, data: dict[str, Any]) -> None:
        if not data:
            return
        table = self.table_registry.get(table_name)
        with self._get_engine(table_name).begin() as conn:
            conn.execute(insert(table), data)

    def insert_many(self, table_name: str, data: list[dict[str, Any]]) -> int:
        if not data:
            return 0
        table = self.table_registry.get(table_name)
        with self._get_engine(table_name).begin() as conn:
            result = conn.execute(insert(table), data)
            return result.rowcount

    def select_all_with_columns(self, table_name: str) -> list[tuple[tuple[str, Any], ...]]:
        """Select rows from a table. Return a list of hashable tuples."""
        table = self.table_registry.get(table_name)
        with self._get_engine(table_name).connect() as conn:
            rows = conn.execute(select(table)).fetchall()
            columns = table.c.keys()
            return [tuple(zip(columns, row)) for row in rows]

    def select_where_with_columns(
            self,
            table: "Table",
            where: dict[str, Any] | ClauseElement | None = None
    ) -> list[tuple[tuple[str, Any], ...]]:
        """Select rows from a table with specific columns.

        Return a list of hashable tuples. ``IN`` collections in ``where`` are
        split into batches that fit the dialect parameter limit.

        :param table: SQLAlchemy ``Table`` to select from.
        :param where: Dictionary of column-value pairs to filter by, a SQLAlchemy
            clause, or ``None`` to select every row.
        :return: List of tuples containing column-value pairs.
        """
        self.create_table(table.name)  # Ensure the table exists

        columns = table.c.keys()
        engine = self._get_engine(table.name)

        if not isinstance(where, dict):
            query = select(table)
            if where is not None:
                query = query.where(where)
            with engine.begin() as conn:
                rows = conn.execute(query).fetchall()
            return [tuple(zip(columns, row)) for row in rows]

        in_filters = {key: value for key, value in where.items()
                      if key in columns and _is_in_value(value)}
        if not in_filters:
            query = select(table)
            for key, value in where.items():
                if key in columns:
                    query = query.where(table.c[key] == value)
            with engine.begin() as conn:
                rows = conn.execute(query).fetchall()
            return [tuple(zip(columns, row)) for row in rows]

        scalar_filters = {key: value for key, value in where.items()
                          if key in columns and not _is_in_value(value)}

        query, in_values = _apply_filters(select(table), table, scalar_filters, in_filters)
        chunked_rows = cast(list[Any], self._run_chunked(
            engine,
            query,
            in_values,
            mode="rows",
            reserved=len(scalar_filters),
        ))
        return [tuple(zip(columns, row)) for row in chunked_rows]

    def count(self, table_name: str) -> int:
        table = self.table_registry.get(table_name)
        with self._get_engine(table_name).connect() as conn:
            row = conn.execute(select(func.count()).select_from(table))
            return cast(int, row.scalar())

    def delete_all(self, table_name: str) -> int:
        table = self.table_registry.get(table_name)
        with self._get_engine(table_name).begin() as conn:
            result = conn.execute(delete(table))
            return result.rowcount

    def delete_where(self, table_name: str, where: dict[str, Any] | ClauseElement | None) -> int:
        """Delete rows from a table where the specified conditions are met.

        Supports equality filters and ``IN`` collections, which are split into
        batches that fit the dialect parameter limit.

        :param table_name: Name of the table to delete from.
        :param where: Dictionary of column names and values. A scalar value is
            compared with equality, and a collection is compared with ``IN``.
        :return: Number of rows deleted.
        :raises ValueError: If ``where`` is empty.
        """
        if not where:
            raise ValueError(
                "The 'where' parameter must be a non-empty dictionary. Multiple-table criteria within Delete are not supported.")

        table = self.table_registry.get(table_name)
        engine = self._get_engine(table_name)
        in_filters = {key: value for key, value in where.items() if _is_in_value(value)}

        if not in_filters:
            query = delete(table)
            for key, value in where.items():
                query = query.where(table.c[key] == value)
            with engine.begin() as conn:
                result = conn.execute(query)
            return result.rowcount

        scalar_filters = {key: value for key, value in where.items()
                          if not _is_in_value(value)}

        query, in_values = _apply_filters(delete(table), table, scalar_filters, in_filters)
        return cast(int, self._run_chunked(
            engine,
            query,
            in_values,
            mode="rowcount",
            reserved=len(scalar_filters),
        ))

    def upsert_many(self, table_name: str, data: list[dict[str, Any]], conflict_cols: list[str],
                     exclude_cols: list[str] | None = None, batch_size: int = 1000) -> int:
        """Perform an upsert (insert, or update the conflicting row) operation.

        :param table_name: Name of the table.
        :param data: List of dictionaries containing the data to upsert.
        :param conflict_cols: List of columns to check for conflicts. ( unique keys and primary keys )
        :param exclude_cols: Optional list of columns to exclude from the UPDATE SET clause,
            preserving their existing values on conflict.
        :return: Number of rows affected.
        :raises ValueError: If data is empty or unsupported dialect.
        """
        if not data:
            return 0

        table: Table = self.table_registry.get(table_name)
        update_cols = [col for col in data[0].keys()
                       if col not in conflict_cols and col not in (exclude_cols or [])]

        # NOTE general insert doesn't have on_conflict
        if self._get_engine(table_name).dialect.name == "postgresql":
            insert_stmt = pg_insert(table)
        elif self._get_engine(table_name).dialect.name == "sqlite":
            insert_stmt = sqlite_insert(table)
        else:
            raise ValueError(f"Unsupported dialect: {self._get_engine(table_name).dialect.name}")

        # add on_conflict clause
        update_stmt = insert_stmt.on_conflict_do_update(
            index_elements=conflict_cols,
            set_={col: getattr(insert_stmt.excluded, col) for col in update_cols}
        )

        total_rows = 0
        with self._get_engine(table_name).begin() as conn:
            for i in range(0, len(data), batch_size):
                batch = data[i:i + batch_size]
                result = conn.execute(update_stmt, batch)
                total_rows += result.rowcount

        return total_rows

    def count_where(self, table_name: str, where: dict[str, Any]) -> int:
        """Count the number of rows in a table that match a given condition."""
        table = self.table_registry.get(table_name)
        query = select(func.count()).select_from(table)
        for key, value in where.items():
            query = query.where(getattr(table.c, key) == value)
        with self._get_engine(table_name).connect() as conn:
            row = conn.execute(query).scalar()
        return cast(int, row) if row is not None else 0


    def update_where(self, table_name: str, values: dict[str, Any], where: dict[str, Any]) -> int:
        """Update rows in a table where conditions are met.

        Supports equality filters and ``IN`` collections, which are split into
        batches that fit the dialect parameter limit.

        :param table_name: Name of the table to update.
        :param values: Dictionary of column names and new values to set.
        :param where: Dictionary of column names and values. A scalar value is
            compared with equality, and a collection is compared with ``IN``.
        :return: Number of rows updated.
        """
        table = self.table_registry.get(table_name)
        engine = self._get_engine(table_name)
        in_filters = {key: value for key, value in where.items() if _is_in_value(value)}

        if not in_filters:
            query = table.update().values(**values)
            for key, value in where.items():
                query = query.where(table.c[key] == value)
            with engine.begin() as conn:
                result = conn.execute(query)
            return result.rowcount

        scalar_filters = {key: value for key, value in where.items()
                          if not _is_in_value(value)}

        query, in_values = _apply_filters(
            table.update().values(**values), table, scalar_filters, in_filters)
        return cast(int, self._run_chunked(
            engine,
            query,
            in_values,
            mode="rowcount",
            reserved=len(scalar_filters) + len(values),
        ))

    def select_latest_inner_jobs(
            self,
            innerjobs_table: Table,
            job_names: list[str] | None = None
    ) -> list[dict[str, object]]:
        """Select the latest row for each job name from the inner jobs table.

        If ``job_names`` is provided, only those jobs are considered and the
        ``IN`` filter is split into batches that fit the dialect limit.

        :param innerjobs_table: SQLAlchemy ``Table`` object for the inner jobs.
        :param job_names: Optional list of job names to filter by.
        :return: List of dictionaries with the latest row per job name.
        """
        engine = self._get_engine(innerjobs_table.name)
        row_number = func.row_number().over(
            partition_by=innerjobs_table.c.job_name,
            order_by=desc(innerjobs_table.c.timestamp)
        ).label('row_number')

        inner = select(*innerjobs_table.c, row_number)
        if job_names:
            inner = inner.where(
                innerjobs_table.c.job_name.in_(bindparam("in_job_name", expanding=True)))
        subquery = inner.alias('subq')
        query = select(*(col for col in subquery.c if col.name != 'row_number')).where(
            subquery.c.row_number == 1)

        if job_names:
            # The ``row_number = 1`` predicate adds one bound parameter.
            chunked_rows = cast(list[Any], self._run_chunked(
                engine,
                query,
                {"in_job_name": job_names},
                mode="rows",
                reserved=1,
            ))
            return [dict(row._mapping) for row in chunked_rows]

        with engine.connect() as conn:
            result = conn.execute(query)
            return [dict(row) for row in result.mappings().all()]

    def select_last_with_columns(self, table_name: str, columns: list[str] | None = None,
                                 order_by: str = "modified") -> dict[str, Any] | None:
        """Return the latest row from a table ordered by a descending column.

        :param table_name: Name of the table to select from.
        :param columns: Optional list of column names to include. If None, all columns are included.
        :param order_by: Column used to pick the latest row. Defaults to ``modified``.
        :return: Dictionary representing the latest row, or None if the table is empty.
        """
        table: Table = self.table_registry.get(table_name)
        self.create_table(table.name)

        col_keys = columns if columns is not None else list(table.c.keys())
        selected_cols = [table.c[col] for col in col_keys]

        stmt = select(*selected_cols).order_by(desc(table.c[order_by])).limit(1)
        with self._get_engine(table_name).connect() as conn:
            row = conn.execute(stmt).fetchone()

        return dict(zip(col_keys, row)) if row else None
