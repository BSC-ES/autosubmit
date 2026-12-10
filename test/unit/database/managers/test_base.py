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
from contextlib import nullcontext as does_not_raise

import pytest
from sqlalchemy import event

from autosubmit.database.managers.base import DbManager
from autosubmit.database.models.tables import ExperimentTable, WrapperJobsTable
from autosubmit.database.utils import SQLITE_MAX_PARAMS


def test_insert_rejects_empty_data():
    db_manager = DbManager(db_path=":memory:", schema='abc')
    with does_not_raise():
        db_manager.insert(ExperimentTable.name, {})


def test_insert_many_rejects_empty_data():
    db_manager = DbManager(db_path=":memory:", schema='abc')
    assert 0 == db_manager.insert_many(ExperimentTable.name, [])


def test_delete_where_raises_empty_data():
    db_manager = DbManager(db_path=":memory:", schema='abc')
    with pytest.raises(ValueError):
        db_manager.delete_where(ExperimentTable.name, {})


def _tiny_batch_size(*_args, **_kwargs) -> int:
    """Force a two-row batch so chunking boundaries are exercised."""
    return 2


class _MaxParamsRecorder:
    """Record the largest number of bound parameters seen in a single statement."""

    def __init__(self) -> None:
        """Start the counter at zero."""
        self.max_params = 0

    def __call__(self, conn, cursor, statement, parameters, context, executemany) -> None:
        """Update the maximum with the bound-parameter count of this statement."""
        if parameters is not None:
            self.max_params = max(self.max_params, len(parameters))


def _seed_experiments(db_manager: DbManager, count: int) -> list[str]:
    """Create the experiment table, insert ``count`` rows, and return their names."""
    db_manager.create_table(ExperimentTable.name)
    names = [f"job{i}" for i in range(count)]
    db_manager.insert_many(ExperimentTable.name, [
        {"id": i, "name": name, "description": "initial", "autosubmit_version": "4.2.0"}
        for i, name in enumerate(names)
    ])
    return names


@pytest.mark.parametrize("method", ["select", "delete", "update"])
@pytest.mark.parametrize("container", [list, tuple, set])
def test_where_in_is_batched(monkeypatch, method: str, container):
    """A large ``IN`` list is split into batches and returns the same result."""
    monkeypatch.setattr(
        "autosubmit.database.managers.base.batch_size_for", _tiny_batch_size)
    db_manager = DbManager(db_path=":memory:", schema="abc")
    names = _seed_experiments(db_manager, 7)
    values = container(names)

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


@pytest.mark.parametrize("method", ["select", "delete", "update"])
def test_where_in_empty_matches_nothing(monkeypatch, method: str):
    """An empty ``IN`` collection matches no rows instead of failing."""
    monkeypatch.setattr(
        "autosubmit.database.managers.base.batch_size_for", _tiny_batch_size)
    db_manager = DbManager(db_path=":memory:", schema="abc")
    _seed_experiments(db_manager, 3)

    if method == "select":
        assert db_manager.select_where_with_columns(ExperimentTable, {"name": []}) == []
    elif method == "delete":
        assert db_manager.delete_where(ExperimentTable.name, {"name": []}) == 0
        assert db_manager.count(ExperimentTable.name) == 3
    else:
        assert db_manager.update_where(
            ExperimentTable.name, {"description": "x"}, {"name": []}) == 0


def test_in_over_sqlite_limit_is_batched():
    """A list larger than the parameter limit never exceeds it in one statement."""
    db_manager = DbManager(db_path=":memory:", schema="abc")
    names = _seed_experiments(db_manager, SQLITE_MAX_PARAMS + 50)

    recorder = _MaxParamsRecorder()
    event.listen(db_manager.engine, "before_cursor_execute", recorder)

    rows = db_manager.select_where_with_columns(ExperimentTable, {"name": names})
    assert len(rows) == len(names)
    assert db_manager.delete_where(ExperimentTable.name, {"name": names}) == len(names)
    assert recorder.max_params <= SQLITE_MAX_PARAMS


def test_select_latest_inner_jobs_is_batched(monkeypatch):
    """``select_latest_inner_jobs`` splits the job-name list and keeps the latest row."""
    monkeypatch.setattr(
        "autosubmit.database.managers.base.batch_size_for", _tiny_batch_size)
    db_manager = DbManager(db_path=":memory:", schema="abc")
    db_manager.create_table(WrapperJobsTable.name)
    job_names = ["j1", "j2", "j3", "j4"]
    db_manager.insert_many(WrapperJobsTable.name, [
        {"package_id": package_id, "package_name": "pkg", "job_name": name,
         "timestamp": f"2024-01-0{package_id}"}
        for name in job_names
        for package_id in (1, 2)
    ])

    table = db_manager.table_registry.get(WrapperJobsTable.name)
    rows = db_manager.select_latest_inner_jobs(table, job_names)

    assert len(rows) == len(job_names)
    assert {row["job_name"] for row in rows} == set(job_names)
    assert {row["timestamp"] for row in rows} == {"2024-01-02"}
