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

from autosubmit.database.managers.job_list import JobsDbManager
from autosubmit.database.models.tables import ExperimentStructureTable, JobsTable
from autosubmit.database.schema_version import get_schema_version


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
    "parent_status,accepted_statuses,fail_count,retrials,expect_child",
    [
        ("COMPLETED", "RUNNING", 0, 0, False),
        ("COMPLETED", "RUNNING,SUCCEEDED", 0, 0, True),
        ("COMPLETED", "COMPLETED", 0, 0, True),
        ("COMPLETED", "SKIPPED", 0, 0, False),
        ("FAILED", "FAILED", 1, 2, False),
        ("FAILED", "FAILED", 2, 2, True),
    ],
    ids=[
        "strict_running",
        "relaxed_running",
        "strict_completed",
        "strict_skipped",
        "retriable_failed",
        "exhausted_failed",
    ],
)
def test_select_children_jobs_honours_start_conditions(
    tmp_path, parent_status, accepted_statuses, fail_count, retrials, expect_child
):
    """select_children_jobs uses the exact start condition and parent retry finality."""
    with patch("autosubmit.config.basicconfig.BasicConfig.LOCAL_ROOT_DIR", str(tmp_path)):
        mgr = JobsDbManager(schema="test_schema_children")
        mgr.create_table(JobsTable.name)
        mgr.create_table(ExperimentStructureTable.name)
        jobs_table = mgr.table_registry.get(JobsTable.name)
        mgr.upsert_many(jobs_table.name, [
            {"name": "parent", "status": parent_status, "fail_count": fail_count,
             "retrials": retrials},
            {"name": "child", "status": "WAITING", "fail_count": 0, "retrials": 0},
        ], ["name"])
        structure = mgr.table_registry.get(ExperimentStructureTable.name)
        mgr.insert_many(structure.name, [{
            "e_from": "parent",
            "e_to": "child",
            "accepted_statuses": accepted_statuses,
            "from_step": 0,
            "is_satisfied": False,
        }])

        result = mgr.select_children_jobs([{"name": "parent", "status": parent_status}])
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


@pytest.mark.parametrize(
    "db_fail_count, db_retrials, memory_fail_count, memory_retrials, expect_child",
    [
        (1, 2, 2, 2, True),
        (2, 2, 1, 2, False),
    ],
    ids=["memory-exhausted", "memory-retriable"],
)
def test_select_children_jobs_prefers_in_memory_retry_counters(
    tmp_path, db_fail_count, db_retrials, memory_fail_count, memory_retrials, expect_child
):
    """In-memory retry counters override the database values for edge retry finality."""
    with patch("autosubmit.config.basicconfig.BasicConfig.LOCAL_ROOT_DIR", str(tmp_path)):
        mgr = JobsDbManager(schema="test_schema_children_retry_counters")
        mgr.create_table(JobsTable.name)
        mgr.create_table(ExperimentStructureTable.name)
        jobs_table = mgr.table_registry.get(JobsTable.name)
        mgr.upsert_many(jobs_table.name, [
            {"name": "parent", "status": "FAILED", "fail_count": db_fail_count,
             "retrials": db_retrials},
            {"name": "child", "status": "WAITING", "fail_count": 0, "retrials": 0},
        ], ["name"])
        structure = mgr.table_registry.get(ExperimentStructureTable.name)
        mgr.insert_many(structure.name, [{
            "e_from": "parent",
            "e_to": "child",
            "accepted_statuses": "FAILED",
            "from_step": 0,
            "is_satisfied": False,
        }])

        result = mgr.select_children_jobs([{
            "name": "parent",
            "status": "FAILED",
            "fail_count": memory_fail_count,
            "retrials": memory_retrials,
        }])
        names = [
            job["name"] if isinstance(job, dict) else dict(job)["name"]
            for job in result
        ]

        assert ("child" in names) is expect_child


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

    assert mgr.update_outgoing_edges_satisfied("parent", "FAILED", 0, True) is False
    assert _edge_flags(mgr, structure) == {"child1": False, "child2": False}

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
        {"e_from": "p3", "e_to": "c4", "accepted_statuses": "FAILED",
         "from_step": 0, "is_satisfied": True},
    ])

    mgr.update_outgoing_edges_satisfied_batch([
        ("p1", "COMPLETED", 0, False),
        ("p2", "RUNNING", 2, False),
        ("p3", "FAILED", 0, True),
    ])

    flags = {
        (row["e_from"], row["e_to"]): row["is_satisfied"]
        for row in (dict(raw) for raw in mgr.select_all_with_columns(structure.name))
    }
    assert flags == {
        ("p1", "c1"): True, ("p2", "c2"): True, ("p2", "c3"): False, ("p3", "c4"): False,
    }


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
