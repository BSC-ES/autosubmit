# Copyright 2015-2025 Earth Sciences Department, BSC-CNS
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

from collections.abc import Callable, Iterator
from typing import Any
from unittest.mock import create_autospec, patch

import pytest
from sqlalchemy import event

from autosubmit.database.managers.job_list import JobsDbManager
from autosubmit.database.models.tables import ExperimentStructureTable, JobsTable
from autosubmit.database.schema_version import get_schema_version
from autosubmit.database.utils import chunked


@pytest.fixture
def traced_mgr(tmp_path) -> Iterator[tuple[JobsDbManager, Callable[..., int]]]:
    """Yield a SQLite manager and a callable with the largest parameter count seen."""
    with patch("autosubmit.config.basicconfig.BasicConfig.LOCAL_ROOT_DIR", str(tmp_path)):
        mgr = JobsDbManager(schema="test_schema_chunked")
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

        event.listen(mgr.engine, "before_cursor_execute", record_statement_size)
        try:
            yield mgr, max_params
        finally:
            event.remove(mgr.engine, "before_cursor_execute", record_statement_size)


def test_jobs_db_manager_records_schema_version(tmp_path):
    """JobsDbManager records its schema version in schema_version."""
    with patch("autosubmit.config.basicconfig.BasicConfig.LOCAL_ROOT_DIR", str(tmp_path)):
        mgr = JobsDbManager(schema="test_schema_version")
        mgr.create_table(JobsTable.name)

        version = get_schema_version(mgr.engine, mgr._schema_version_table, mgr.schema)

        assert version == JobsDbManager.SCHEMA_VERSION


def test_load_job_by_name_case_insensitive(tmp_path):
    """A database job resolves even when the looked up name differs in case."""
    with patch("autosubmit.config.basicconfig.BasicConfig.LOCAL_ROOT_DIR", str(tmp_path)):
        mgr = JobsDbManager(schema="test_schema_job_name_case")
        mgr.create_table(JobsTable.name)
        mgr.upsert_many(JobsTable.name, [
            {"name": "a000_20000101_fc0_SIM", "status": "COMPLETED", "fail_count": 0},
        ], ["name"])

        loaded = mgr.load_job_by_name_case_insensitive("a000_20000101_FC0_SIM")

        assert loaded is not None
        assert loaded["name"] == "a000_20000101_fc0_SIM"


def test_save_job_log_includes_updated_stats(tmp_path):
    """save_job_log persists and loads updated_stats correctly."""
    with patch("autosubmit.config.basicconfig.BasicConfig.LOCAL_ROOT_DIR", str(tmp_path)):
        from autosubmit.job.job import Job
        from autosubmit.job.job_common import Status
        mgr = JobsDbManager(schema="test_schema_stats")
        mgr.create_table(JobsTable.name)

        table = mgr.table_registry.get(JobsTable.name)
        mgr.upsert_many(table.name, [{"name": "dummy", "status": "COMPLETED", "updated_log": 0, "updated_stats": 0, "fail_count": 0}], ["name"])

        job = Job("dummy", 1, Status.WAITING, 0)
        job.updated_log = 2
        job.updated_stats = 1
        job.status = Status.COMPLETED
        job.local_logs = ("out", "err")
        job.remote_logs = ("rout", "rerr")

        mgr.save_job_log(job)

        loaded = mgr.load_job_by_name("dummy")
        assert loaded is not None
        assert loaded["updated_log"] == 2
        assert loaded["updated_stats"] == 1


def test_save_jobs_preserves_log_counters_for_non_waiting_ready(tmp_path):
    """save_jobs preserves updated_log / updated_stats for non-WAITING/READY jobs."""
    with patch("autosubmit.config.basicconfig.BasicConfig.LOCAL_ROOT_DIR", str(tmp_path)):
        from autosubmit.job.job import Job
        from autosubmit.job.job_common import Status
        mgr = JobsDbManager(schema="test_schema_preserve")
        mgr.create_table(JobsTable.name)

        table = mgr.table_registry.get(JobsTable.name)
        mgr.upsert_many(table.name, [{
            "name": "dummy", "status": "COMPLETED",
            "local_logs_out": "out", "local_logs_err": "err",
            "remote_logs_out": "rout", "remote_logs_err": "rerr",
            "updated_log": 1, "updated_stats": 2, "fail_count": 0,
        }], ["name"])

        job = Job("dummy", 1, Status.COMPLETED, 0)
        job.status = Status.COMPLETED
        mgr.save_jobs([job])

        loaded = mgr.load_job_by_name("dummy")
        assert loaded["updated_log"] == 1
        assert loaded["updated_stats"] == 2


def test_save_jobs_resets_log_counters_for_waiting(tmp_path):
    """save_jobs resets updated_log / updated_stats to 0 for WAITING jobs."""
    with patch("autosubmit.config.basicconfig.BasicConfig.LOCAL_ROOT_DIR", str(tmp_path)):
        from autosubmit.job.job import Job
        from autosubmit.job.job_common import Status
        mgr = JobsDbManager(schema="test_schema_waiting")
        mgr.create_table(JobsTable.name)

        table = mgr.table_registry.get(JobsTable.name)
        mgr.upsert_many(table.name, [{
            "name": "dummy", "status": "WAITING",
            "local_logs_out": "out", "local_logs_err": "err",
            "remote_logs_out": "rout", "remote_logs_err": "rerr",
            "updated_log": 1, "updated_stats": 2, "fail_count": 0,
        }], ["name"])

        job = Job("dummy", 1, Status.WAITING, 0)
        job.status = Status.WAITING
        mgr.save_jobs([job], reset_log_counters=True)

        loaded = mgr.load_job_by_name("dummy")
        assert loaded["updated_log"] == 0
        assert loaded["updated_stats"] == 0


def test_reset_updated_logs_resets_only_fail_count_zero(tmp_path):
    """reset_updated_logs resets counters for fail_count==0, leaves others untouched."""
    with patch("autosubmit.config.basicconfig.BasicConfig.LOCAL_ROOT_DIR", str(tmp_path)):
        mgr = JobsDbManager(schema="test_schema_reset_logs")
        mgr.create_table(JobsTable.name)

        table = mgr.table_registry.get(JobsTable.name)
        mgr.upsert_many(table.name, [
            {"name": "clean_job", "status": "COMPLETED",
             "updated_log": 5, "updated_stats": 3, "fail_count": 0},
            {"name": "failed_job", "status": "FAILED",
             "updated_log": 5, "updated_stats": 3, "fail_count": 2},
        ], ["name"])

        mgr.reset_updated_logs()

        clean = mgr.load_job_by_name("clean_job")
        assert clean["updated_log"] == 0
        assert clean["updated_stats"] == 0

        failed = mgr.load_job_by_name("failed_job")
        assert failed["updated_log"] == 5
        assert failed["updated_stats"] == 3


def test_save_jobs_resets_log_counters_for_ready(tmp_path):
    """save_jobs resets updated_log / updated_stats to 0 for READY jobs."""
    with patch("autosubmit.config.basicconfig.BasicConfig.LOCAL_ROOT_DIR", str(tmp_path)):
        from autosubmit.job.job import Job
        from autosubmit.job.job_common import Status
        mgr = JobsDbManager(schema="test_schema_ready")
        mgr.create_table(JobsTable.name)

        table = mgr.table_registry.get(JobsTable.name)
        mgr.upsert_many(table.name, [{
            "name": "dummy", "status": "READY",
            "local_logs_out": "out", "local_logs_err": "err",
            "remote_logs_out": "rout", "remote_logs_err": "rerr",
            "updated_log": 1, "updated_stats": 2, "fail_count": 0,
        }], ["name"])

        job = Job("dummy", 1, Status.READY, 0)
        job.status = Status.READY
        mgr.save_jobs([job], reset_log_counters=True)

        loaded = mgr.load_job_by_name("dummy")
        assert loaded["updated_log"] == 0
        assert loaded["updated_stats"] == 0


def test_select_job_names_by_sections(tmp_path):
    """select_job_names_by_sections returns job names from DB filtered by section and status."""
    with patch("autosubmit.config.basicconfig.BasicConfig.LOCAL_ROOT_DIR", str(tmp_path)):
        mgr = JobsDbManager(schema="test_schema_names_by_sections")
        mgr.create_table(JobsTable.name)

        table = mgr.table_registry.get(JobsTable.name)
        mgr.upsert_many(table.name, [
            {"name": "job1", "section": "SEC1", "status": "COMPLETED", "fail_count": 0},
            {"name": "job2", "section": "SEC1", "status": "READY", "fail_count": 0},
            {"name": "job3", "section": "SEC2", "status": "COMPLETED", "fail_count": 0},
        ], ["name"])

        assert mgr.select_job_names_by_sections(["SEC1"]) == {"job1", "job2"}

        assert mgr.select_job_names_by_sections(["SEC2"]) == {"job3"}

        assert mgr.select_job_names_by_sections(["SEC1"], exclude_completed=True) == {"job2"}

        assert mgr.select_job_names_by_sections(["SEC1"], exclude_names={"job1"}) == {"job2"}

        assert mgr.select_job_names_by_sections(["SEC1"], status_filter="READY") == {"job2"}

        assert mgr.select_job_names_by_sections(["SEC1", "SEC2"]) == {"job1", "job2", "job3"}


def test_select_job_names_large_exclude_is_not_bound(
        traced_mgr: tuple[JobsDbManager, Callable[..., int]]) -> None:
    """A large ``exclude_names`` set is subtracted in Python, not bound in SQL."""
    mgr, max_params = traced_mgr
    # The base query binds only the section IN and the status filter.
    limit = 2
    mgr.create_table(JobsTable.name)
    table = mgr.table_registry.get(JobsTable.name)
    names = [f"job{i}" for i in range(10)]
    mgr.upsert_many(table.name, [
        {"name": name, "section": "SEC1", "status": "READY", "fail_count": 0}
        for name in names
    ] + [
        {"name": "completed_job", "section": "SEC1", "status": "COMPLETED",
         "fail_count": 0},
    ], ["name"])
    exclude_names = set(names[:8])
    max_params(reset=True)

    result = mgr.select_job_names_by_sections(
        ["SEC1"], exclude_names=exclude_names, exclude_completed=True)

    assert result == set(names[8:])
    assert "completed_job" not in result
    assert 0 < max_params() <= limit


def test_select_job_names_by_sections_chunked(
        monkeypatch: pytest.MonkeyPatch,
        traced_mgr: tuple[JobsDbManager, Callable[..., int]]) -> None:
    """select_job_names_by_sections chunks sections and preserves all filters."""
    mgr, max_params = traced_mgr
    limit = 4
    mgr.create_table(JobsTable.name)
    table = mgr.table_registry.get(JobsTable.name)
    sections = [*(f"SEC{i}" for i in range(9)), "", "SEC0", "", "SEC5"]
    unique_sections = list(dict.fromkeys(sections))
    # The old direct binding bound every requested section plus the two status
    # literals, which exceeds the forced limit.
    assert len(unique_sections) + 2 > limit
    mgr.upsert_many(table.name, [
        {"name": "ready_sec0", "section": "SEC0", "status": "READY", "fail_count": 0},
        {"name": "ready_sec1", "section": "SEC1", "status": "READY", "fail_count": 0},
        {"name": "running_sec2", "section": "SEC2", "status": "RUNNING", "fail_count": 0},
        {"name": "completed_sec3", "section": "SEC3", "status": "COMPLETED", "fail_count": 0},
        {"name": "ready_sec7", "section": "SEC7", "status": "READY", "fail_count": 0},
        {"name": "ready_empty", "section": "", "status": "READY", "fail_count": 0},
        {"name": "ready_other", "section": "OTHER", "status": "READY", "fail_count": 0},
    ], ["name"])
    monkeypatch.setattr(
        "autosubmit.database.utils.max_params", lambda _dialect: limit)
    max_params(reset=True)
    section_queries = 0

    def count_section_queries(
            conn: Any, cursor: Any, statement: str, parameters: Any,
            context: Any, executemany: bool) -> None:
        nonlocal section_queries
        if "jobs.section IN" in statement:
            section_queries += 1

    event.listen(mgr.engine, "before_cursor_execute", count_section_queries)
    try:
        result = mgr.select_job_names_by_sections(
            sections, exclude_names={"ready_sec7"},
            exclude_completed=True, status_filter="READY")
    finally:
        event.remove(
            mgr.engine, "before_cursor_execute", count_section_queries)

    assert result == {"ready_sec0", "ready_sec1", "ready_empty"}
    # 10 unique sections in chunks of two. Duplicates must not add queries.
    assert section_queries == 5
    assert mgr.select_job_names_by_sections([]) == set()
    assert 0 < max_params() <= limit


def test_select_loadable_jobs_sections_chunked(
        monkeypatch: pytest.MonkeyPatch,
        traced_mgr: tuple[JobsDbManager, Callable[..., int]]) -> None:
    """select_loadable_inner_jobs chunks sections and preserves blocking rules."""
    mgr, max_params = traced_mgr
    limit = 8
    unique_sections = [f"SEC{i}" for i in range(9)]
    sections = unique_sections + ["SEC0"] * 6
    # The forced limit leaves a batch of seven sections per query, so the nine
    # unique sections require multiple chunks.
    assert len(unique_sections) > limit - 1
    mgr.create_table(JobsTable.name)
    mgr.create_table(ExperimentStructureTable.name)
    table = mgr.table_registry.get(JobsTable.name)
    structure = mgr.table_registry.get(ExperimentStructureTable.name)
    mgr.upsert_many(table.name, [
        {"name": "blocked_cross", "section": "SEC0", "status": "WAITING", "fail_count": 0},
        {"name": "satisfied_child", "section": "SEC1", "status": "WAITING", "fail_count": 0},
        {"name": "completed_parent_child", "section": "SEC2", "status": "WAITING",
         "fail_count": 0},
        {"name": "same_section_child", "section": "SEC3", "status": "WAITING",
         "fail_count": 0},
        {"name": "other_chunk_child", "section": "SEC0", "status": "WAITING",
         "fail_count": 0},
        {"name": "no_edge_child", "section": "SEC4", "status": "WAITING", "fail_count": 0},
        {"name": "null_section_child", "section": "SEC5", "status": "WAITING",
         "fail_count": 0},
        {"name": "missing_parent_child", "section": "SEC7", "status": "WAITING",
         "fail_count": 0},
        {"name": "unblocked_then_blocked_child", "section": "SEC4", "status": "WAITING", "fail_count": 0},
        {"name": "blocked_then_unblocked_child", "section": "SEC4", "status": "WAITING", "fail_count": 0},
        {"name": "unblocked_two_child", "section": "SEC3", "status": "WAITING", "fail_count": 0},
        {"name": "completed_inner", "section": "SEC0", "status": "COMPLETED",
         "fail_count": 0},
        {"name": "outside_job", "section": "OUTSIDE", "status": "WAITING", "fail_count": 0},
        {"name": "already_loaded", "section": "SEC0", "status": "WAITING", "fail_count": 0},
        {"name": "blocked_parent", "section": "OUTSIDE", "status": "RUNNING",
         "fail_count": 0},
        {"name": "satisfied_parent", "section": "OUTSIDE", "status": "RUNNING",
         "fail_count": 0},
        {"name": "completed_parent", "section": "OUTSIDE", "status": "COMPLETED",
         "fail_count": 0},
        {"name": "same_section_parent", "section": "SEC3", "status": "RUNNING",
         "fail_count": 0},
        {"name": "other_chunk_parent", "section": "SEC8", "status": "RUNNING",
         "fail_count": 0},
        {"name": "null_section_parent", "section": None, "status": "RUNNING",
         "fail_count": 0},
    ], ["name"])
    mgr.insert_many(structure.name, [
        {"e_from": "blocked_parent", "e_to": "blocked_cross",
         "accepted_statuses": "COMPLETED", "from_step": 0, "is_satisfied": False},
        {"e_from": "satisfied_parent", "e_to": "satisfied_child",
         "accepted_statuses": "COMPLETED", "from_step": 0, "is_satisfied": True},
        {"e_from": "completed_parent", "e_to": "completed_parent_child",
         "accepted_statuses": "COMPLETED", "from_step": 0, "is_satisfied": False},
        {"e_from": "same_section_parent", "e_to": "same_section_child",
         "accepted_statuses": "COMPLETED", "from_step": 0, "is_satisfied": False},
        {"e_from": "other_chunk_parent", "e_to": "other_chunk_child",
         "accepted_statuses": "COMPLETED", "from_step": 0, "is_satisfied": False},
        {"e_from": "null_section_parent", "e_to": "null_section_child",
         "accepted_statuses": "COMPLETED", "from_step": 0, "is_satisfied": False},
        {"e_from": "missing_parent", "e_to": "missing_parent_child",
         "accepted_statuses": "COMPLETED", "from_step": 0, "is_satisfied": False},
        {"e_from": "satisfied_parent", "e_to": "unblocked_then_blocked_child", "accepted_statuses": "COMPLETED", "from_step": 0, "is_satisfied": True},
        {"e_from": "blocked_parent", "e_to": "unblocked_then_blocked_child", "accepted_statuses": "COMPLETED", "from_step": 0, "is_satisfied": False},
        {"e_from": "blocked_parent", "e_to": "blocked_then_unblocked_child", "accepted_statuses": "COMPLETED", "from_step": 0, "is_satisfied": False},
        {"e_from": "satisfied_parent", "e_to": "blocked_then_unblocked_child", "accepted_statuses": "COMPLETED", "from_step": 0, "is_satisfied": True},
        {"e_from": "satisfied_parent", "e_to": "unblocked_two_child", "accepted_statuses": "COMPLETED", "from_step": 0, "is_satisfied": True},
        {"e_from": "same_section_parent", "e_to": "unblocked_two_child", "accepted_statuses": "COMPLETED", "from_step": 0, "is_satisfied": False},
    ])
    monkeypatch.setattr(
        "autosubmit.database.utils.max_params", lambda _dialect: limit)
    already_loaded = {"already_loaded", "same_section_parent", "other_chunk_parent"}
    max_params(reset=True)
    section_queries = 0

    def count_section_queries(
            conn: Any, cursor: Any, statement: str, parameters: Any,
            context: Any, executemany: bool) -> None:
        nonlocal section_queries
        if "jobs.section IN" in statement:
            section_queries += 1

    event.listen(mgr.engine, "before_cursor_execute", count_section_queries)
    try:
        candidates = mgr.select_loadable_inner_jobs(sections, already_loaded)
    finally:
        event.remove(
            mgr.engine, "before_cursor_execute", count_section_queries)
    names = [dict(candidate)["name"] for candidate in candidates]
    expected = {
        "satisfied_child", "completed_parent_child", "same_section_child",
        "other_chunk_child", "no_edge_child", "null_section_child",
        "missing_parent_child", "unblocked_two_child",
    }

    assert set(names) == expected
    assert len(names) == len(expected)
    # 9 unique sections in chunks of seven. Duplicates must not add queries.
    assert section_queries == 2
    assert all(isinstance(candidate, tuple) for candidate in candidates)
    assert all(
        all(isinstance(pair, tuple) and len(pair) == 2 for pair in candidate)
        for candidate in candidates
    )
    assert 0 < max_params() <= limit
    assert mgr.select_loadable_inner_jobs([], set()) == []


def test_select_loadable_jobs_many_chunks(
        monkeypatch: pytest.MonkeyPatch,
        traced_mgr: tuple[JobsDbManager, Callable[..., int]]) -> None:
    """The chunked query runs for every chunk when more than two are needed."""
    mgr, max_params = traced_mgr
    limit = 4
    sections = [f"SEC{i}" for i in range(15)]
    names = [f"job{i}" for i in range(15)]
    mgr.create_table(JobsTable.name)
    mgr.create_table(ExperimentStructureTable.name)
    table = mgr.table_registry.get(JobsTable.name)
    mgr.upsert_many(table.name, [
        {"name": name, "section": section, "status": "WAITING", "fail_count": 0}
        for name, section in zip(names, sections)
    ], ["name"])
    monkeypatch.setattr(
        "autosubmit.database.utils.max_params", lambda _dialect: limit)
    max_params(reset=True)
    section_queries = 0

    def count_section_queries(
            conn: Any, cursor: Any, statement: str, parameters: Any,
            context: Any, executemany: bool) -> None:
        nonlocal section_queries
        if "jobs.section IN" in statement:
            section_queries += 1

    event.listen(mgr.engine, "before_cursor_execute", count_section_queries)
    try:
        candidates = mgr.select_loadable_inner_jobs(sections, set())
    finally:
        event.remove(
            mgr.engine, "before_cursor_execute", count_section_queries)
    candidate_names = [dict(candidate)["name"] for candidate in candidates]

    assert set(candidate_names) == set(names)
    assert len(candidate_names) == len(names)
    # 15 unique sections in chunks of three.
    assert section_queries == 5
    assert 0 < max_params() <= limit


def test_select_loadable_jobs_large_loaded_set_not_bound(
        monkeypatch: pytest.MonkeyPatch,
        traced_mgr: tuple[JobsDbManager, Callable[..., int]]) -> None:
    """Large ``already_loaded_names`` are filtered in Python, not bound in SQL."""
    mgr, max_params = traced_mgr
    # Fixed query params: section IN and the status literal.
    # Keeping the ceiling low catches binding already_loaded in SQL.
    limit = 6
    mgr.create_table(JobsTable.name)
    mgr.create_table(ExperimentStructureTable.name)
    table = mgr.table_registry.get(JobsTable.name)
    structure = mgr.table_registry.get(ExperimentStructureTable.name)
    names = [f"inner{i}" for i in range(12)]
    mgr.upsert_many(table.name, [
        {"name": name, "section": "INNER", "status": "WAITING", "fail_count": 0}
        for name in names
    ] + [
        {"name": "blocked_child", "section": "INNER", "status": "WAITING", "fail_count": 0},
        {"name": "completed_parent_child", "section": "INNER", "status": "WAITING", "fail_count": 0},
        {"name": "satisfied_parent_child", "section": "INNER", "status": "WAITING", "fail_count": 0},
        {"name": "same_section_child", "section": "INNER", "status": "WAITING", "fail_count": 0},
        {"name": "outside_job", "section": "OTHER", "status": "WAITING", "fail_count": 0},
        {"name": "completed_inner", "section": "INNER", "status": "COMPLETED", "fail_count": 0},
        {"name": "inner_parent", "section": "INNER", "status": "RUNNING", "fail_count": 0},
        {"name": "blocked_parent", "section": "OTHER", "status": "RUNNING", "fail_count": 0},
        {"name": "completed_parent", "section": "OTHER", "status": "COMPLETED", "fail_count": 0},
        {"name": "satisfied_parent", "section": "OTHER", "status": "RUNNING", "fail_count": 0},
    ], ["name"])
    mgr.insert_many(structure.name, [
        {"e_from": "blocked_parent", "e_to": "blocked_child",
         "accepted_statuses": "COMPLETED", "from_step": 0, "is_satisfied": False},
        {"e_from": "completed_parent", "e_to": "completed_parent_child",
         "accepted_statuses": "COMPLETED", "from_step": 0, "is_satisfied": False},
        {"e_from": "satisfied_parent", "e_to": "satisfied_parent_child",
         "accepted_statuses": "COMPLETED", "from_step": 0, "is_satisfied": True},
        {"e_from": "inner_parent", "e_to": "same_section_child",
         "accepted_statuses": "COMPLETED", "from_step": 0, "is_satisfied": False},
    ])
    already_loaded = set(names[:10]) | {"already_loaded_but_absent", "inner_parent"}
    monkeypatch.setattr(
        "autosubmit.database.utils.max_params", lambda _dialect: limit)
    max_params(reset=True)

    expected = set(names[10:]) | {
        "completed_parent_child", "satisfied_parent_child", "same_section_child",
    }

    candidates = mgr.select_loadable_inner_jobs(["INNER"], already_loaded)

    assert {dict(candidate)["name"] for candidate in candidates} == expected
    assert all(isinstance(candidate, tuple) for candidate in candidates)
    assert 0 < max_params() <= limit


def test_count_non_completed_parents_chunked(
        monkeypatch: pytest.MonkeyPatch,
        traced_mgr: tuple[JobsDbManager, Callable[..., int]]) -> None:
    """The parent count chunks remaining names and stays within the parameter limit."""
    mgr, max_params = traced_mgr
    limit = 4
    mgr.create_table(JobsTable.name)
    mgr.create_table(ExperimentStructureTable.name)
    table = mgr.table_registry.get(JobsTable.name)
    structure = mgr.table_registry.get(ExperimentStructureTable.name)
    parent_statuses = {
        "loaded_a": "RUNNING",
        "completed_p": "COMPLETED",
        "outside_a": "RUNNING",
        "outside_b": "FAILED",
        "outside_c": "WAITING",
    }
    mgr.upsert_many(table.name, [
        {"name": name, "status": status, "fail_count": 0}
        for name, status in parent_statuses.items()
    ] + [
        {"name": f"rem{i}", "status": "WAITING", "fail_count": 0}
        for i in range(12)
    ], ["name"])
    remaining_names = {f"rem{i}" for i in range(12)}
    edges = [
        ("loaded_a", "rem0"),
        ("loaded_a", "rem1"),
        ("completed_p", "rem2"),
        ("completed_p", "rem3"),
        ("outside_a", "rem4"),
        ("outside_a", "rem5"),
        ("outside_b", "rem6"),
        ("outside_c", "rem7"),
        ("outside_c", "rem8"),
        ("outside_c", "rem9"),
    ]
    mgr.insert_many(structure.name, [
        {"e_from": e_from, "e_to": e_to} for e_from, e_to in edges
    ])
    monkeypatch.setattr(
        "autosubmit.database.utils.max_params", lambda _dialect: limit)

    assert mgr.count_non_completed_parents_not_in_memory(set(), set()) == 0
    max_params(reset=True)

    assert mgr.count_non_completed_parents_not_in_memory(
        remaining_names, {"loaded_a"}) == 6
    assert 0 < max_params() <= limit


def test_select_active_jobs_large_members_not_bound(
        traced_mgr: tuple[JobsDbManager, Callable[..., int]]) -> None:
    """Large ``members`` lists are filtered in Python, not bound in SQL."""
    mgr, max_params = traced_mgr
    # Fixed query params: status IN (5 values) plus the WAITING literal.
    # Keeping the ceiling low catches binding members in SQL.
    limit = 8
    mgr.create_table(JobsTable.name)
    mgr.create_table(ExperimentStructureTable.name)
    table = mgr.table_registry.get(JobsTable.name)
    structure = mgr.table_registry.get(ExperimentStructureTable.name)
    members = [f"member{i}" for i in range(10)]
    mgr.upsert_many(table.name, [
        {"name": "in_list", "status": "READY", "member": "member0", "fail_count": 0},
        {"name": "no_member", "status": "READY", "member": None, "fail_count": 0},
        {"name": "not_in_list", "status": "READY", "member": "other", "fail_count": 0},
        {"name": "waiting_unblocked", "status": "WAITING", "member": None,
         "fail_count": 0},
        {"name": "waiting_blocked", "status": "WAITING", "member": None,
         "fail_count": 0},
        {"name": "satisfied_parent", "status": "COMPLETED", "member": None,
         "fail_count": 0},
        {"name": "failed_edge_parent", "status": "COMPLETED", "member": None,
         "fail_count": 0},
    ], ["name"])
    mgr.insert_many(structure.name, [
        {"e_from": "satisfied_parent", "e_to": "waiting_unblocked",
         "accepted_statuses": "COMPLETED", "from_step": 0, "is_satisfied": True},
        {"e_from": "failed_edge_parent", "e_to": "waiting_blocked",
         "accepted_statuses": "FAILED", "from_step": 0, "is_satisfied": False},
    ])
    max_params(reset=True)

    members_result = mgr.select_active_jobs(members=members)
    empty_result = mgr.select_active_jobs(members=[])
    all_result = mgr.select_active_jobs()

    assert {dict(job)["name"] for job in members_result} == {
        "in_list", "no_member", "waiting_unblocked",
    }
    assert {dict(job)["name"] for job in empty_result} == {
        "no_member", "waiting_unblocked",
    }
    assert {dict(job)["name"] for job in all_result} == {
        "in_list", "no_member", "not_in_list", "waiting_unblocked",
    }
    assert 0 < max_params() <= limit


def test_select_children_jobs_large_children_chunked(
        monkeypatch: pytest.MonkeyPatch,
        traced_mgr: tuple[JobsDbManager, Callable[..., int]]) -> None:
    """The child-edge lookup chunks ``e_to`` and preserves satisfaction and members."""
    mgr, max_params = traced_mgr
    limit = 4
    mgr.create_table(JobsTable.name)
    mgr.create_table(ExperimentStructureTable.name)
    table = mgr.table_registry.get(JobsTable.name)
    structure = mgr.table_registry.get(ExperimentStructureTable.name)
    children = [f"child{i}" for i in range(10)]
    members = [f"member{i}" for i in range(10)]
    child_members = ["member0"] * 7 + [None, "not-in-list", "member1"]
    mgr.upsert_many(table.name, [
        # The RUNNING database status is overridden by the in-memory COMPLETED status.
        {"name": "parent", "status": "RUNNING", "member": None, "fail_count": 0},
        {"name": "zz_blocked_parent", "status": "WAITING", "member": None,
         "fail_count": 0},
        {"name": "multi_parent_child", "status": "WAITING", "member": "member0",
         "fail_count": 0},
    ] + [
        # child6 is in members but unsatisfied, child7 has no member,
        # child8 is satisfied but not in members.
        {"name": name, "status": "WAITING", "member": member, "fail_count": 0}
        for name, member in zip(children, child_members)
    ], ["name"])
    mgr.insert_many(structure.name, [
        {"e_from": "parent", "e_to": name,
         "accepted_statuses": "RUNNING" if i == 6 else "COMPLETED",
         "from_step": 0, "is_satisfied": False}
        for i, name in enumerate(children)
    ] + [
        {"e_from": "parent", "e_to": "multi_parent_child",
         "accepted_statuses": "COMPLETED", "from_step": 0, "is_satisfied": False},
        {"e_from": "zz_blocked_parent", "e_to": "multi_parent_child",
         "accepted_statuses": "COMPLETED", "from_step": 0, "is_satisfied": False},
    ])
    monkeypatch.setattr(
        "autosubmit.database.utils.max_params", lambda _dialect: limit)
    max_params(reset=True)

    result = mgr.select_children_jobs(
        [{"name": "parent", "status": "COMPLETED"}], members=members)
    names = [dict(job)["name"] for job in result]

    assert set(names) == {"parent"} | set(children[:6]) | {children[7], children[9]}
    assert len(names) == len(set(names))

    unfiltered_result = mgr.select_children_jobs(
        [{"name": "parent", "status": "COMPLETED"}], members=None)
    unfiltered_names = [dict(job)["name"] for job in unfiltered_result]

    assert set(unfiltered_names) == (
        {"parent"} | set(children[:6]) | {children[7], children[8], children[9]}
    )

    empty_members_result = mgr.select_children_jobs(
        [{"name": "parent", "status": "COMPLETED"}], members=[])
    empty_members_names = [dict(job)["name"] for job in empty_members_result]

    assert set(empty_members_names) == {"parent", children[7]}
    assert 0 < max_params() <= limit


@pytest.mark.parametrize(
    "accepted_statuses,expect_child",
    [
        ("RUNNING", False),
        ("RUNNING,SUCCEEDED", True),
        ("COMPLETED", True),
        ("SKIPPED", False),
    ],
    ids=["strict_running", "relaxed_running", "strict_completed", "strict_skipped"],
)
def test_select_children_jobs_honours_start_conditions(
    tmp_path, accepted_statuses, expect_child
):
    """select_children_jobs uses the exact start condition of the edge."""
    with patch("autosubmit.config.basicconfig.BasicConfig.LOCAL_ROOT_DIR", str(tmp_path)):
        mgr = JobsDbManager(schema="test_schema_children")
        mgr.create_table(JobsTable.name)
        mgr.create_table(ExperimentStructureTable.name)
        jobs_table = mgr.table_registry.get(JobsTable.name)
        mgr.upsert_many(jobs_table.name, [
            {"name": "parent", "status": "COMPLETED", "fail_count": 0},
            {"name": "child", "status": "WAITING", "fail_count": 0},
        ], ["name"])
        structure = mgr.table_registry.get(ExperimentStructureTable.name)
        mgr.insert_many(structure.name, [{
            "e_from": "parent",
            "e_to": "child",
            "accepted_statuses": accepted_statuses,
            "from_step": 0,
            "is_satisfied": False,
        }])

        result = mgr.select_children_jobs([{"name": "parent", "status": "COMPLETED"}])
        names = [
            job["name"] if isinstance(job, dict) else dict(job)["name"]
            for job in result
        ]

        assert ("child" in names) is expect_child


def test_select_children_jobs_prefers_in_memory_zero_step(tmp_path):
    """A zero checkpoint step in memory must not fall back to the database value."""
    with patch("autosubmit.config.basicconfig.BasicConfig.LOCAL_ROOT_DIR", str(tmp_path)):
        mgr = JobsDbManager(schema="test_schema_children_zero_step")
        mgr.create_table(JobsTable.name)
        mgr.create_table(ExperimentStructureTable.name)
        jobs_table = mgr.table_registry.get(JobsTable.name)
        mgr.upsert_many(jobs_table.name, [
            {"name": "parent", "status": "RUNNING", "current_checkpoint_step": 3, "fail_count": 0},
            {"name": "child", "status": "WAITING", "current_checkpoint_step": 0, "fail_count": 0},
        ], ["name"])
        structure = mgr.table_registry.get(ExperimentStructureTable.name)
        mgr.insert_many(structure.name, [{
            "e_from": "parent",
            "e_to": "child",
            "accepted_statuses": "RUNNING",
            "from_step": 3,
            "is_satisfied": False,
        }])

        result = mgr.select_children_jobs([
            {"name": "parent", "status": "RUNNING", "current_checkpoint_step": 0},
        ])
        names = [
            job["name"] if isinstance(job, dict) else dict(job)["name"]
            for job in result
        ]

        assert "child" not in names


def test_select_children_jobs_does_not_duplicate_loaded_child(tmp_path):
    """A child already in memory is not selected again from the database."""
    with patch("autosubmit.config.basicconfig.BasicConfig.LOCAL_ROOT_DIR", str(tmp_path)):
        mgr = JobsDbManager(schema="test_schema_children_memory")
        mgr.create_table(JobsTable.name)
        mgr.create_table(ExperimentStructureTable.name)
        jobs_table = mgr.table_registry.get(JobsTable.name)
        mgr.upsert_many(jobs_table.name, [
            {"name": "parent", "status": "COMPLETED", "fail_count": 0},
            {"name": "child", "status": "WAITING", "fail_count": 0},
        ], ["name"])
        structure = mgr.table_registry.get(ExperimentStructureTable.name)
        mgr.insert_many(structure.name, [{
            "e_from": "parent",
            "e_to": "child",
            "accepted_statuses": "COMPLETED",
            "from_step": 0,
            "is_satisfied": False,
        }])

        result = mgr.select_children_jobs([
            {"name": "parent", "status": "COMPLETED"},
            {"name": "child", "status": "WAITING"},
        ])
        names = [
            job["name"] if isinstance(job, dict) else dict(job)["name"]
            for job in result
        ]

        assert names.count("child") == 1


def _edge_flags(mgr, structure) -> dict:
    """Return the ``is_satisfied`` flag per outgoing edge of the test parent."""
    return {
        dict(row)["e_to"]: dict(row)["is_satisfied"]
        for row in mgr.select_where_with_columns(structure, {"e_from": "parent"})
    }


def test_outgoing_edges_satisfied_lifecycle():
    """update writes both directions and reset clears the stored satisfaction flags."""
    mgr = JobsDbManager(schema="test_schema_edges_lifecycle")
    mgr.create_table(ExperimentStructureTable.name)
    structure = mgr.table_registry.get(ExperimentStructureTable.name)
    mgr.insert_many(structure.name, [
        {"e_from": "parent", "e_to": "child1", "accepted_statuses": "FAILED",
         "from_step": 0, "is_satisfied": False},
        {"e_from": "parent", "e_to": "child2", "accepted_statuses": "COMPLETED",
         "from_step": 0, "is_satisfied": False},
    ])

    assert mgr.update_outgoing_edges_satisfied("parent", "FAILED", 0) is True
    assert _edge_flags(mgr, structure) == {"child1": True, "child2": False}

    assert mgr.update_outgoing_edges_satisfied("parent", "COMPLETED", 0) is True
    assert _edge_flags(mgr, structure) == {"child1": False, "child2": True}

    assert mgr.reset_outgoing_edges_satisfied("parent") is True
    assert _edge_flags(mgr, structure) == {"child1": False, "child2": False}
    assert mgr.reset_outgoing_edges_satisfied("parent") is False

def test_update_outgoing_edges_uses_parent_checkpoint_step():
    """One parent counter satisfies each outgoing edge with its own from_step."""
    mgr = JobsDbManager(schema="test_schema_edges_steps")
    mgr.create_table(ExperimentStructureTable.name)
    structure = mgr.table_registry.get(ExperimentStructureTable.name)
    mgr.insert_many(structure.name, [
        {"e_from": "parent", "e_to": "child1", "accepted_statuses": "RUNNING",
         "from_step": 1, "is_satisfied": False},
        {"e_from": "parent", "e_to": "child2", "accepted_statuses": "RUNNING",
         "from_step": 3, "is_satisfied": False},
    ])

    assert mgr.update_outgoing_edges_satisfied("parent", "RUNNING", 2) is True

    assert _edge_flags(mgr, structure) == {"child1": True, "child2": False}


def test_update_outgoing_edges_satisfied_batch():
    """The batch reconciles many parents with their own status and checkpoint step."""
    mgr = JobsDbManager(schema="test_schema_edges_batch")
    mgr.create_table(ExperimentStructureTable.name)
    structure = mgr.table_registry.get(ExperimentStructureTable.name)
    mgr.insert_many(structure.name, [
        {"e_from": "p1", "e_to": "c1", "accepted_statuses": "COMPLETED",
         "from_step": 0, "is_satisfied": False},
        {"e_from": "p2", "e_to": "c2", "accepted_statuses": "RUNNING",
         "from_step": 2, "is_satisfied": True},
        {"e_from": "p2", "e_to": "c3", "accepted_statuses": "RUNNING",
         "from_step": 3, "is_satisfied": False},
    ])

    mgr.update_outgoing_edges_satisfied_batch([("p1", "COMPLETED", 0), ("p2", "RUNNING", 2)])

    flags = {
        (row["e_from"], row["e_to"]): row["is_satisfied"]
        for row in (dict(raw) for raw in mgr.select_all_with_columns(structure.name))
    }
    assert flags == {("p1", "c1"): True, ("p2", "c2"): True, ("p2", "c3"): False}


def test_remaining_blocked_by_package(tmp_path):
    """remaining_blocked_by_package returns True only when all parents are within package/remaining/COMPLETED."""
    with patch("autosubmit.config.basicconfig.BasicConfig.LOCAL_ROOT_DIR", str(tmp_path)):
        mgr = JobsDbManager(schema="test_schema_blocked")
        mgr.create_table(JobsTable.name)
        mgr.create_table(ExperimentStructureTable.name)

        jobs_table = mgr.table_registry.get(JobsTable.name)
        mgr.upsert_many(jobs_table.name, [
            {"name": "pkg_job", "status": "READY", "fail_count": 0},
            {"name": "rem_job", "status": "WAITING", "fail_count": 0},
            {"name": "chain_job", "status": "WAITING", "fail_count": 0},
            {"name": "ext_failed", "status": "FAILED", "fail_count": 0},
            {"name": "ext_completed", "status": "COMPLETED", "fail_count": 0},
        ], ["name"])

        structure = mgr.table_registry.get(ExperimentStructureTable.name)
        mgr.insert_many(structure.name, [
            {"e_from": "pkg_job", "e_to": "rem_job"},
            {"e_from": "rem_job", "e_to": "chain_job"},
        ])

        # rem_job's parent is in package → blocked
        assert mgr.remaining_blocked_by_package({"rem_job"}, {"pkg_job"}) is True

        # chain_job's parent (rem_job) is blocked only by remaining → blocked
        assert mgr.remaining_blocked_by_package({"chain_job"}, {"rem_job"}) is True

        # empty remaining_names → vacuously blocked
        assert mgr.remaining_blocked_by_package(set(), {"pkg_job"}) is True

        # add external parent for rem_job
        mgr.insert_many(structure.name, [
            {"e_from": "ext_failed", "e_to": "rem_job"},
        ])

        # rem_job now has external FAILED parent → not blocked
        assert mgr.remaining_blocked_by_package({"rem_job"}, {"pkg_job"}) is False

        # replace external FAILED with COMPLETED
        mgr.upsert_many(jobs_table.name, [
            {"name": "ext_failed", "status": "COMPLETED", "fail_count": 0},
        ], ["name"])

        # COMPLETED parent is allowed → blocked
        assert mgr.remaining_blocked_by_package({"rem_job"}, {"pkg_job"}) is True


def test_remaining_blocked_large_remaining_chunked(
        monkeypatch: pytest.MonkeyPatch,
        traced_mgr: tuple[JobsDbManager, Callable[..., int]]) -> None:
    """The blocked check queries every chunk and stays within the parameter limit."""
    mgr, max_params = traced_mgr
    limit = 4
    mgr.create_table(JobsTable.name)
    mgr.create_table(ExperimentStructureTable.name)
    table = mgr.table_registry.get(JobsTable.name)
    structure = mgr.table_registry.get(ExperimentStructureTable.name)
    blocked_names = [f"blocked{i}" for i in range(6)]
    open_names = [f"open{i}" for i in range(6)]
    mgr.upsert_many(table.name, [
        {"name": "pkg_parent", "status": "READY", "fail_count": 0},
        {"name": "outside_parent", "status": "FAILED", "fail_count": 0},
    ] + [
        {"name": name, "status": "WAITING", "fail_count": 0}
        for name in blocked_names + open_names
    ], ["name"])
    mgr.insert_many(structure.name, [
        {"e_from": "pkg_parent", "e_to": blocked_names[0]},
        {"e_from": blocked_names[0], "e_to": blocked_names[1]},
        {"e_from": "pkg_parent", "e_to": open_names[0]},
        {"e_from": "outside_parent", "e_to": open_names[-1]},
    ])
    monkeypatch.setattr(
        "autosubmit.database.utils.max_params", lambda _dialect: limit)

    # Sort before chunking so the second-chunk blocker is hash-seed independent.
    def sorted_chunked(items: list[str], size: int) -> Iterator[list[str]]:
        return chunked(sorted(items), size)

    monkeypatch.setattr(
        "autosubmit.database.managers.job_list.chunked", sorted_chunked)
    max_params(reset=True)

    chunk_queries = 0

    def count_blocked_chunk_query(
            conn: Any, cursor: Any, statement: str, parameters: Any,
            context: Any, executemany: bool) -> None:
        nonlocal chunk_queries
        if "experiment_structure.e_to IN" in statement:
            chunk_queries += 1

    event.listen(mgr.engine, "before_cursor_execute", count_blocked_chunk_query)
    try:
        assert mgr.remaining_blocked_by_package(
            set(blocked_names), {"pkg_parent"}) is True
        assert chunk_queries == 2
        chunk_queries = 0
        assert mgr.remaining_blocked_by_package(
            set(open_names), {"pkg_parent"}) is False
        assert chunk_queries == 2
    finally:
        event.remove(
            mgr.engine, "before_cursor_execute", count_blocked_chunk_query)
    assert 0 < max_params() <= limit


def test_save_jobs_persists_platform_name(tmp_path):
    """save_jobs writes platform_name to the jobs table (#3176)."""
    with patch("autosubmit.config.basicconfig.BasicConfig.LOCAL_ROOT_DIR", str(tmp_path)):
        from autosubmit.job.job import Job
        from autosubmit.job.job_common import Status
        mgr = JobsDbManager(schema="test_schema_platform_name")
        mgr.create_table(JobsTable.name)

        job = Job("dummy", 1, Status.COMPLETED, 0)
        job.platform_name = "LOCAL"
        mgr.save_jobs([job])

        loaded = mgr.load_job_by_name("dummy")
        assert loaded["platform_name"] == "LOCAL"


def test_save_jobs_persists_local_logs_on_insert_and_update(tmp_path):
    """save_jobs writes local_logs_out/err both for new rows and existing rows (#3176)."""
    with patch("autosubmit.config.basicconfig.BasicConfig.LOCAL_ROOT_DIR", str(tmp_path)):
        from autosubmit.job.job import Job
        from autosubmit.job.job_common import Status
        mgr = JobsDbManager(schema="test_schema_local_logs")
        mgr.create_table(JobsTable.name)

        job = Job("dummy", 1, Status.COMPLETED, 0)
        job.local_logs = ("dummy.1.out", "dummy.1.err")
        mgr.save_jobs([job])

        loaded = mgr.load_job_by_name("dummy")
        assert loaded["local_logs_out"] == "dummy.1.out"
        assert loaded["local_logs_err"] == "dummy.1.err"

        job.local_logs = ("dummy.2.out", "dummy.2.err")
        mgr.save_jobs([job])

        loaded = mgr.load_job_by_name("dummy")
        assert loaded["local_logs_out"] == "dummy.2.out"
        assert loaded["local_logs_err"] == "dummy.2.err"


def _job(**overrides):
    base = {
        'chunk': 1, 'date': '1990-01-01', 'split': 1, 'splits': 2,
        'name': 'test_job', 'section': 'TEST_SECTION',
        'script_name': 'test.cmd', 'status': 'WAITING',
        'member': 'fc0',
    }
    base.update(overrides)
    return base


def _should_delete(job, section_diff):
    mgr = create_autospec(JobsDbManager, instance=True)
    return JobsDbManager._should_delete_job(mgr, job, section_diff)


@pytest.mark.parametrize(
    'job_overrides,section_diff,expected',
    [
        pytest.param(
            {'split': 3, 'date': '1990-01-01', 'chunk': 1}, {'splits': '5'}, False,
            id="int_splits_within_bounds",
        ),
        pytest.param(
            {'split': 3, 'date': '1990-01-01', 'chunk': 1}, {'splits': '2'}, True,
            id="int_splits_exceeded",
        ),
        pytest.param(
            {'split': 1, 'date': '1990-01-01', 'chunk': 1}, {"splits": "{'19900101': [2]}"}, False,
            id="dict_splits_within_bounds",
        ),
        pytest.param(
            {'split': 3, 'date': '1990-01-01', 'chunk': 1}, {"splits": "{'19900101': [2]}"}, True,
            id="dict_splits_exceeded",
        ),
        pytest.param(
            {'split': 1, 'date': '1990-02-01', 'chunk': 1}, {"splits": "{'19900101': [2]}"}, True,
            id="dict_splits_date_missing",
        ),
        pytest.param(
            {'split': 4, 'date': '1990-01-01', 'chunk': 2}, {"splits": "{'19900101': [2, 4]}"}, False,
            id="dict_splits_chunk2_within_bounds",
        ),
        pytest.param(
            {'split': 5, 'date': '1990-01-01', 'chunk': 2}, {"splits": "{'19900101': [2, 4]}"}, True,
            id="dict_splits_chunk2_exceeded",
        ),
        pytest.param(
            {'split': -1, 'date': '1990-01-01', 'chunk': 1}, {"splits": "{'19900101': [2]}"}, True,
            id="dict_splits_negative_split",
        ),
        pytest.param(
            {'split': 2, 'date': '1990-01-01', 'chunk': 1}, {"splits": "{'19900101': [2]}"}, False,
            id="dict_splits_exact_boundary",
        ),
    ],
)
def test_should_delete_job_splits(job_overrides, section_diff, expected):
    assert _should_delete(_job(**job_overrides), section_diff) is expected
