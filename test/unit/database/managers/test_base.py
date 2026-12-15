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

"""Unit tests for ``autosubmit.database.managers.base``."""
from collections.abc import Callable, Iterator
from contextlib import nullcontext as does_not_raise
from typing import Any

import pytest
from sqlalchemy import event

from autosubmit.database.managers.base import DbManager
from autosubmit.database.models.tables import ExperimentTable, WrapperJobsTable


@pytest.fixture
def db_manager() -> DbManager:
    """Return an isolated in-memory SQLite database manager."""
    return DbManager(db_path=":memory:", schema="abc")


_TINY_BATCH_SIZE = 2


@pytest.fixture
def max_params_seen(db_manager: DbManager) -> Iterator[Callable[..., int]]:
    """Return a callable with the largest per-execution parameter count.

    Passing ``reset=True`` clears the recorded maximum before returning it.
    """
    largest = 0

    def record_statement_size(
            conn: Any, cursor: Any, statement: str, parameters: Any,
            context: Any, executemany: bool) -> None:
        nonlocal largest
        if parameters is None:
            return
        if executemany:
            if parameters:
                largest = max(largest, len(parameters[0]))
            return
        largest = max(largest, len(parameters))

    def max_params(*, reset: bool = False) -> int:
        nonlocal largest
        seen = largest
        if reset:
            largest = 0
        return seen

    event.listen(db_manager.engine, "before_cursor_execute", record_statement_size)
    try:
        yield max_params
    finally:
        event.remove(db_manager.engine, "before_cursor_execute", record_statement_size)


def _tiny_batch_size(*_args: object, **_kwargs: object) -> int:
    """Force a two-row batch so chunking boundaries are exercised."""
    return _TINY_BATCH_SIZE


def test_insert_rejects_empty_data(db_manager: DbManager) -> None:
    with does_not_raise():
        db_manager.insert(ExperimentTable.name, {})


def test_insert_many_rejects_empty_data(db_manager: DbManager) -> None:
    assert 0 == db_manager.insert_many(ExperimentTable.name, [])


def test_delete_where_raises_empty_data(db_manager: DbManager) -> None:
    with pytest.raises(ValueError):
        db_manager.delete_where(ExperimentTable.name, {})


@pytest.mark.parametrize(
    "method, container",
    [
        ("select", list),
        ("select", tuple),
        ("select", set),
        ("select", frozenset),
        ("delete", tuple),
        ("update", set),
    ],
    ids=[
        "select|list",
        "select|tuple",
        "select|set",
        "select|frozenset",
        "delete|tuple",
        "update|set",
    ],
)
def test_where_in_is_batched(
        monkeypatch: pytest.MonkeyPatch,
        db_manager: DbManager,
        seed_experiments: Callable[[DbManager, int], list[str]],
        max_params_seen: Callable[..., int],
        method: str,
        container: type[Any]) -> None:
    """An ``IN`` collection is split into batches no larger than the forced batch size."""
    monkeypatch.setattr(
        "autosubmit.database.managers.base.batch_size_for", _tiny_batch_size)
    names = seed_experiments(db_manager, 7)
    values = container(names)
    max_params_seen(reset=True)

    if method == "select":
        rows = db_manager.select_where_with_columns(ExperimentTable, {"name": values})
        assert {dict(row)["name"] for row in rows} == set(names)
    elif method == "delete":
        assert db_manager.delete_where(ExperimentTable.name, {"name": values}) == 7
        assert db_manager.count(ExperimentTable.name) == 0
    else:
        assert db_manager.update_where(
            ExperimentTable.name, {"description": "updated"}, {"name": values}) == 7
        rows = db_manager.select_where_with_columns(ExperimentTable, {"description": "updated"})
        assert len(rows) == 7

    assert max_params_seen() <= _TINY_BATCH_SIZE


def test_where_in_batches_roll_back_together(
        monkeypatch: pytest.MonkeyPatch,
        db_manager: DbManager,
        seed_experiments: Callable[[DbManager, int], list[str]]) -> None:
    """A failure in a later batch rolls back the batches already executed."""
    monkeypatch.setattr(
        "autosubmit.database.managers.base.batch_size_for", _tiny_batch_size)
    names = seed_experiments(db_manager, 4)
    executed = 0

    def fail_on_second_batch(
            conn: Any, cursor: Any, statement: str, parameters: Any,
            context: Any, executemany: bool) -> None:
        nonlocal executed
        executed += 1
        if executed == 2:
            raise RuntimeError("second batch failed")

    event.listen(db_manager.engine, "before_cursor_execute", fail_on_second_batch)
    try:
        with pytest.raises(RuntimeError):
            db_manager.delete_where(ExperimentTable.name, {"name": names})
    finally:
        event.remove(db_manager.engine, "before_cursor_execute", fail_on_second_batch)

    assert executed == 2
    assert db_manager.count(ExperimentTable.name) == len(names)


@pytest.mark.parametrize(
    "method",
    ["select", "delete", "update"],
    ids=["select", "delete", "update"],
)
def test_where_in_empty_matches_nothing(
        db_manager: DbManager,
        seed_experiments: Callable[[DbManager, int], list[str]],
        method: str) -> None:
    """An empty ``IN`` collection matches no rows instead of failing."""
    seed_experiments(db_manager, 3)

    if method == "select":
        assert db_manager.select_where_with_columns(ExperimentTable, {"name": []}) == []
    elif method == "delete":
        assert db_manager.delete_where(ExperimentTable.name, {"name": []}) == 0
        assert db_manager.count(ExperimentTable.name) == 3
    else:
        assert db_manager.update_where(
            ExperimentTable.name, {"description": "x"}, {"name": []}) == 0


def test_where_in_deduplicates_values(
        monkeypatch: pytest.MonkeyPatch,
        db_manager: DbManager,
        seed_experiments: Callable[[DbManager, int], list[str]]) -> None:
    """Duplicate ``IN`` values affect each matching row once."""
    monkeypatch.setattr(
        "autosubmit.database.managers.base.batch_size_for", _tiny_batch_size)
    seed_experiments(db_manager, 3)
    values = ["job0", "job1", "job0", "job2", "job1"]

    rows = db_manager.select_where_with_columns(ExperimentTable, {"name": values})
    assert len(rows) == 3
    assert {dict(row)["name"] for row in rows} == {"job0", "job1", "job2"}

    updated = db_manager.update_where(
        ExperimentTable.name, {"description": "updated"}, {"name": values})
    assert updated == 3
    assert db_manager.delete_where(ExperimentTable.name, {"name": values}) == 3
    assert db_manager.count(ExperimentTable.name) == 0


def test_where_in_multiple_columns(
        monkeypatch: pytest.MonkeyPatch,
        db_manager: DbManager,
        seed_experiments: Callable[[DbManager, int], list[str]],
        max_params_seen: Callable[..., int]) -> None:
    """Multiple ``IN`` columns combine every chunk pair with AND semantics."""
    limit = 8
    monkeypatch.setattr(
        "autosubmit.database.utils.max_params", lambda _dialect: limit)
    seed_experiments(db_manager, 18)
    in_filters = {
        "name": [f"job{i}" for i in range(10)],
        "id": [0, 2, *range(10, 18)],
    }
    max_params_seen(reset=True)

    rows = db_manager.select_where_with_columns(ExperimentTable, in_filters)
    assert {dict(row)["name"] for row in rows} == {"job0", "job2"}
    assert max_params_seen(reset=True) <= limit

    updated = db_manager.update_where(
        ExperimentTable.name, {"description": "updated"}, in_filters)
    assert updated == 2
    assert max_params_seen(reset=True) <= limit

    deleted = db_manager.delete_where(ExperimentTable.name, in_filters)
    assert deleted == 2
    assert db_manager.count(ExperimentTable.name) == 16
    assert max_params_seen(reset=True) <= limit


def test_in_never_exceeds_param_limit(
        monkeypatch: pytest.MonkeyPatch,
        db_manager: DbManager,
        seed_experiments: Callable[[DbManager, int], list[str]],
        max_params_seen: Callable[[], int]) -> None:
    """Every ``IN`` statement stays within the dialect parameter limit.

    The parameter limit is lowered so the regression stays deterministic.
    """
    limit = 8
    monkeypatch.setattr(
        "autosubmit.database.utils.max_params", lambda _dialect: limit)
    names = seed_experiments(db_manager, 20)
    max_params_seen(reset=True)

    selective_rows = db_manager.select_where_with_columns(
        ExperimentTable, {"name": names, "id": 0})
    assert [dict(row)["name"] for row in selective_rows] == ["job0"]
    assert max_params_seen(reset=True) <= limit

    rows = db_manager.select_where_with_columns(
        ExperimentTable, {"name": names, "description": "initial"})
    assert {dict(row)["name"] for row in rows} == set(names)
    assert max_params_seen(reset=True) <= limit

    updated = db_manager.update_where(
        ExperimentTable.name,
        {"description": "updated"},
        {"name": names, "description": "initial"},
    )
    assert updated == len(names)
    assert max_params_seen(reset=True) <= limit

    deleted = db_manager.delete_where(
        ExperimentTable.name, {"name": names, "description": "updated"})
    assert deleted == len(names)
    assert db_manager.count(ExperimentTable.name) == 0
    assert max_params_seen(reset=True) <= limit


def test_select_where_accepts_clause_and_none(
        db_manager: DbManager,
        seed_experiments: Callable[[DbManager, int], list[str]]) -> None:
    """``select_where_with_columns`` supports a SQLAlchemy clause and ``None``."""
    seed_experiments(db_manager, 3)

    by_clause = db_manager.select_where_with_columns(
        ExperimentTable, ExperimentTable.c.name == "job1")
    every_row = db_manager.select_where_with_columns(ExperimentTable, None)

    assert [dict(row)["name"] for row in by_clause] == ["job1"]
    assert len(every_row) == 3


def test_select_where_ignores_unknown_keys(
        db_manager: DbManager,
        seed_experiments: Callable[[DbManager, int], list[str]]) -> None:
    """Unknown dictionary filter keys are ignored."""
    seed_experiments(db_manager, 3)

    rows = db_manager.select_where_with_columns(ExperimentTable, {"unknown": "value"})

    assert len(rows) == 3


def test_select_latest_inner_jobs_is_batched(
        monkeypatch: pytest.MonkeyPatch,
        db_manager: DbManager,
        max_params_seen: Callable[[], int]) -> None:
    """``select_latest_inner_jobs`` chunks job names within the parameter limit."""
    limit = 8
    monkeypatch.setattr(
        "autosubmit.database.utils.max_params", lambda _dialect: limit)
    db_manager.create_table(WrapperJobsTable.name)
    job_names = [f"job{i}" for i in range(20)]
    db_manager.insert_many(WrapperJobsTable.name, [
        {"package_id": package_id, "package_name": "pkg", "job_name": name,
         "timestamp": f"2024-01-{package_id:02d}"}
        for name in job_names
        for package_id in (1, 2)
    ])

    table = db_manager.table_registry.get(WrapperJobsTable.name)
    rows = db_manager.select_latest_inner_jobs(table, job_names)

    assert len(rows) == len(job_names)
    assert {row["job_name"] for row in rows} == set(job_names)
    assert {row["timestamp"] for row in rows} == {"2024-01-02"}
    assert max_params_seen() <= limit
