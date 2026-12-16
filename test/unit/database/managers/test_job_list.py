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

from unittest.mock import create_autospec, patch

import pytest
from sqlalchemy import event

from autosubmit.database.managers.job_list import JobsDbManager
from autosubmit.database.models.tables import (
    ExperimentStructureTable,
    JobsTable,
    WrapperInfoTable,
)
from autosubmit.database.schema_version import get_schema_version


@pytest.fixture
def traced_jobs_db(tmp_path):
    """Yield a JobsDbManager plus executed statements and max parameter count."""
    with patch("autosubmit.config.basicconfig.BasicConfig.LOCAL_ROOT_DIR", str(tmp_path)):
        mgr = JobsDbManager(schema="test_batching")
        statements: list[str] = []
        params = {"max": 0}

        def record(conn, cursor, statement, parameters, context, executemany):
            statements.append(statement)
            count = len(parameters[0]) if executemany and parameters else len(parameters or ())
            params["max"] = max(params["max"], count)

        event.listen(mgr.engine, "before_cursor_execute", record)
        try:
            yield mgr, statements, params
        finally:
            event.remove(mgr.engine, "before_cursor_execute", record)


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


@pytest.mark.parametrize(
    "only_parents,expected_edges",
    [
        (False, {("a0", "a1"), ("a1", "a2"), ("a2", "a3"), ("a3", "a0"), ("x0", "a4"), ("a5", "x1")}),
        (True, {("a0", "a1"), ("a1", "a2"), ("a2", "a3"), ("a3", "a0"), ("a5", "x1")}),
    ],
    ids=["all_sides", "only_parents"],
)
def test_select_edges_batches_by_side(
        monkeypatch, traced_jobs_db, only_parents, expected_edges):
    """select_edges reads each side once with chunked IN filters."""
    mgr, statements, params = traced_jobs_db
    monkeypatch.setattr("autosubmit.database.utils.max_params", lambda _dialect: 4)
    edges = [{"e_from": a, "e_to": b, "accepted_statuses": "COMPLETED",
              "from_step": 0, "is_satisfied": False} for a, b in [
        ("a0", "a1"), ("a1", "a2"), ("a2", "a3"), ("a3", "a0"),
        ("x0", "a4"), ("a5", "x1"), ("x2", "x3"),
    ]]
    mgr.save_edges(edges)
    statements.clear()
    params["max"] = 0

    result = mgr.select_edges([{"name": f"a{i}"} for i in range(6)], only_parents=only_parents)

    actual = {(dict(edge)["e_from"], dict(edge)["e_to"]) for edge in result}
    assert actual == expected_edges
    assert len(result) == len(expected_edges)
    selects = [s for s in statements
               if s.lstrip().upper().startswith("SELECT") and "experiment_structure" in s]
    assert len(selects) == (2 if only_parents else 4)
    assert params["max"] <= 4
    all_edges = {(dict(edge)["e_from"], dict(edge)["e_to"]) for edge in mgr.select_edges([])}
    assert all_edges == {(edge["e_from"], edge["e_to"]) for edge in edges}


def test_select_children_jobs_is_batched(monkeypatch, traced_jobs_db):
    """select_children_jobs batches reads and preserves members and tuple rows."""
    mgr, statements, params = traced_jobs_db
    monkeypatch.setattr("autosubmit.database.utils.max_params", lambda _dialect: 4)
    jobs_table = mgr.table_registry.get(JobsTable.name)
    mgr.create_table(jobs_table.name)
    members = ["fc0", "fc1", None, "fc0", "fc1", None]
    mgr.insert_many(jobs_table.name, [
        {"name": f"p{i}", "status": "COMPLETED", "member": None, "fail_count": 0} for i in range(6)
    ] + [
        {"name": f"c{i}", "status": "WAITING", "member": members[i], "fail_count": 0}
        for i in range(6)
    ])
    mgr.save_edges([
        {"e_from": f"p{i}", "e_to": f"c{i}", "accepted_statuses": "COMPLETED",
         "from_step": 0, "is_satisfied": False} for i in range(6)
    ])
    parents = mgr.select_where_with_columns(jobs_table, {"name": [f"p{i}" for i in range(6)]})
    statements.clear()
    params["max"] = 0

    children = mgr.select_children_jobs(parents, members=["fc0"])

    assert {dict(row)["name"] for row in children} == {f"p{i}" for i in range(6)} | {"c0", "c2", "c3", "c5"}
    assert all(isinstance(row, tuple) for row in children)
    selects = [s for s in statements
               if s.lstrip().upper().startswith("SELECT")
               and ("experiment_structure" in s or "jobs" in s)]
    assert len(selects) == 6
    assert params["max"] <= 4


def test_load_jobs_by_names_batches_and_preserves_order(monkeypatch, traced_jobs_db):
    """load_jobs_by_names batches by limit, keeps first-seen order, and skips empty SQL."""
    mgr, statements, params = traced_jobs_db
    monkeypatch.setattr("autosubmit.database.utils.max_params", lambda _dialect: 4)
    table = mgr.table_registry.get(JobsTable.name)
    mgr.create_table(table.name)
    mgr.insert_many(table.name, [{"name": f"job{i}", "status": "WAITING", "fail_count": 0} for i in range(5)])
    statements.clear()
    params["max"] = 0
    rows = mgr.load_jobs_by_names(["job3", "job0", "missing", "job3", "job4", "job1", "job2", "job0"])
    assert [row["name"] for row in rows] == ["job3", "job0", "job4", "job1", "job2"]
    selects = [s for s in statements if s.lstrip().upper().startswith("SELECT") and "FROM jobs" in s]
    assert len(selects) == 2
    assert params["max"] <= 4
    statements.clear()
    params["max"] = 0
    assert mgr.load_jobs_by_names([]) == []
    assert statements == []


def test_wrapper_status_batching_and_last_wins(monkeypatch, traced_jobs_db):
    """update_wrapper_status groups by final status and keeps the last duplicate."""
    from autosubmit.job.job_common import Status
    mgr, statements, params = traced_jobs_db
    monkeypatch.setattr("autosubmit.database.utils.max_params", lambda _dialect: 4)
    table = mgr.table_registry.get(WrapperInfoTable.name)
    mgr.create_table(table.name)
    mgr.insert_many(table.name, [
        {"name": f"pkg{i}", "id": i, "status": "WAITING"} for i in range(5)
    ])
    packages = [
        {"id": i, "status": status} for i, status in [
            (1, Status.READY), (0, Status.RUNNING), (2, Status.READY),
            (3, Status.READY), (4, Status.READY), (0, Status.READY),
        ]
    ]
    statements.clear()
    params["max"] = 0

    mgr.update_wrapper_status(packages)

    updates = [s for s in statements if s.lstrip().upper().startswith("UPDATE")]
    assert len(updates) == 2
    assert params["max"] <= 4
    rows = {dict(row)["id"]: dict(row)["status"] for row in mgr.select_all_with_columns(table.name)}
    assert rows == {0: "READY", 1: "READY", 2: "READY", 3: "READY", 4: "READY"}
